package native

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"
	"sync"

	"github.com/dgraph-io/badger/v4"
	"github.com/twpayne/go-geom"
	"github.com/twpayne/go-geom/encoding/geojson"
	"github.com/twpayne/go-geom/encoding/wkb"

	"github.com/wisdomatom/stateless-graph/algo"
	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/tok"
	"github.com/wisdomatom/stateless-graph/tok/hnsw"
	"github.com/wisdomatom/stateless-graph/tok/index"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/worker"
	"github.com/wisdomatom/stateless-graph/x"
)

// VectorMatch holds a matched UID along with its computed similarity score and distance.
type VectorMatch struct {
	UID      uint64
	Score    float64
	Distance float64
}

// decodeStoredVal converts a stored types.Val into a Go value suitable for GraphQL.
func decodeStoredVal(rawVal []byte, targetType types.TypeID) (any, bool) {
	if len(rawVal) <= 1 {
		return nil, false
	}
	if targetType == types.PasswordID {
		return nil, false
	}
	dst, err := types.Convert(types.Val{
		Tid:   types.TypeID(rawVal[0]),
		Value: rawVal[1:],
	}, targetType)
	if err != nil {
		return nil, false
	}
	switch v := dst.Value.(type) {
	case geom.T:
		b, merr := geojson.Marshal(v)
		if merr != nil {
			return nil, false
		}
		var m map[string]any
		if uerr := json.Unmarshal(b, &m); uerr != nil {
			return nil, false
		}
		return m, true
	case []float32:
		out := make([]float64, len(v))
		for i, f := range v {
			out[i] = float64(f)
		}
		return out, true
	default:
		return v, true
	}
}

// BatchGetNodeListFields reads scalar list attributes (p.List = true) for a set of UIDs.
func (s *Store) BatchGetNodeListFields(ctx context.Context, ns uint32, uids []uint64, rawAttrs []string) ([]map[string][]any, error) {
	rows := make([]map[string][]any, len(uids))
	for i := range rows {
		rows[i] = make(map[string][]any, len(rawAttrs))
	}
	if len(uids) == 0 || len(rawAttrs) == 0 {
		return rows, nil
	}

	attrIDs := make([]uint32, len(rawAttrs))
	attrTypes := make([]types.TypeID, len(rawAttrs))
	for j, ra := range rawAttrs {
		attrIDs[j] = flat.PredicateToAttrID(ra)
		fullAttr := x.NamespaceAttr(uint64(ns), ra)
		if su, ok := schema.State().Get(ctx, fullAttr); ok {
			attrTypes[j] = types.TypeID(su.ValueType)
		} else {
			attrTypes[j] = types.StringID
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	for i, uid := range uids {
		sid := flat.CalculateShardID(uid, 0)
		for j, attrID := range attrIDs {
			valTypes, valBytesList, err := s.engine.ScanData(rTxn, sid, ns, attrID, uid)
			if err != nil || len(valBytesList) == 0 {
				continue
			}
			vals := make([]any, 0, len(valBytesList))
			for k, vb := range valBytesList {
				raw := make([]byte, 1+len(vb))
				raw[0] = valTypes[k]
				copy(raw[1:], vb)
				if decoded, ok := decodeStoredVal(raw, attrTypes[j]); ok {
					vals = append(vals, decoded)
				}
			}
			if len(vals) > 0 {
				rows[i][rawAttrs[j]] = vals
			}
		}
	}
	return rows, nil
}

// GeoMatch holds a matched UID along with its exact spherical great-circle distance in meters.
type GeoMatch struct {
	UID      uint64
	Distance float64 // meters
}

const (
	earthRadiusMeters  = 6371008.8
	geoScanConcurrency = 16
	geoPreFilterCutoff = 256
	geoPointValLen     = 16 // [lon:float64 BE][lat:float64 BE], <=64B TiKV short_value inlined in Write CF
)

// encodeGeoPointIndexVal encodes a WKB *geom.Point into a 16-byte inline index value
// (inlined in TiKV Write CF, 0 extra Default CF I/O). Returns nil for non-Point geometries.
func encodeGeoPointIndexVal(wkbBytes []byte) []byte {
	g, err := wkb.Unmarshal(wkbBytes)
	if err != nil || g == nil {
		return nil
	}
	pt, ok := g.(*geom.Point)
	if !ok {
		return nil
	}
	coords := pt.Coords()
	if len(coords) < 2 {
		return nil
	}
	buf := make([]byte, geoPointValLen)
	binary.BigEndian.PutUint64(buf[0:8], math.Float64bits(coords[0]))
	binary.BigEndian.PutUint64(buf[8:16], math.Float64bits(coords[1]))
	return buf
}

func decodeGeoPointIndexVal(raw []byte) (lon, lat float64, ok bool) {
	if len(raw) != geoPointValLen {
		return 0, 0, false
	}
	lon = math.Float64frombits(binary.BigEndian.Uint64(raw[0:8]))
	lat = math.Float64frombits(binary.BigEndian.Uint64(raw[8:16]))
	return lon, lat, true
}

// haversineMeters computes exact great-circle spherical distance in meters between (lon1, lat1) and (lon2, lat2).
func haversineMeters(lon1, lat1, lon2, lat2 float64) float64 {
	const degToRad = math.Pi / 180.0
	dLat := (lat2 - lat1) * degToRad
	dLon := (lon2 - lon1) * degToRad
	la1 := lat1 * degToRad
	la2 := lat2 * degToRad
	sinDLat := math.Sin(dLat * 0.5)
	sinDLon := math.Sin(dLon * 0.5)
	a := sinDLat*sinDLat + math.Cos(la1)*math.Cos(la2)*sinDLon*sinDLon
	if a > 1.0 {
		a = 1.0
	}
	return 2.0 * earthRadiusMeters * math.Asin(math.Sqrt(a))
}

func extractRepresentativeCoord(wkbBytes []byte) (lon, lat float64, ok bool) {
	g, err := wkb.Unmarshal(wkbBytes)
	if err != nil || g == nil {
		return 0, 0, false
	}
	coords := g.FlatCoords()
	stride := g.Stride()
	if stride < 2 || len(coords) < 2 {
		return 0, 0, false
	}
	if _, isPt := g.(*geom.Point); isPt {
		return coords[0], coords[1], true
	}
	// Centroid of vertices for Polygon / MultiPoint / LineString
	count := len(coords) / stride
	var sumLon, sumLat float64
	for i := 0; i < count; i++ {
		sumLon += coords[i*stride]
		sumLat += coords[i*stride+1]
	}
	return sumLon / float64(count), sumLat / float64(count), true
}

func (s *Store) scanGeoCandidates(ctx context.Context, ns uint32, attrID uint32, tokens []string, readTs uint64, allowedUIDs map[uint64]struct{}) ([]uint64, error) {
	if allowedUIDs != nil && len(allowedUIDs) == 0 {
		return nil, nil
	}
	// Hybrid Pre-Filter fast path: when selective scalar filters already narrowed candidates
	// to <= 256 UIDs, skip S2 cell index scans and go straight to 1 BatchGet + MatchGeo.
	if allowedUIDs != nil && len(allowedUIDs) <= geoPreFilterCutoff {
		cands := make([]uint64, 0, len(allowedUIDs))
		for u := range allowedUIDs {
			cands = append(cands, u)
		}
		sort.Slice(cands, func(i, j int) bool { return cands[i] < cands[j] })
		return cands, nil
	}

	// Parallel S2 Cell Token scan (up to 16 goroutines sharing the same readTs).
	workers := len(tokens)
	if workers > geoScanConcurrency {
		workers = geoScanConcurrency
	}
	lists := make([]*pb.List, len(tokens))
	jobs := make(chan int, len(tokens))
	for i := range tokens {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rTxn := s.db.NewTransactionAt(readTs, false)
			defer rTxn.Discard()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				uids, serr := s.engine.ScanIndex(rTxn, 0, ns, attrID, []byte(tokens[idx]))
				if serr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = serr
					}
					errMu.Unlock()
					return
				}
				if len(uids) > 0 {
					lists[idx] = &pb.List{Uids: uids}
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	nonEmpty := make([]*pb.List, 0, len(lists))
	for _, l := range lists {
		if l != nil && len(l.Uids) > 0 {
			nonEmpty = append(nonEmpty, l)
		}
	}
	if len(nonEmpty) == 0 {
		return nil, nil
	}
	merged := algo.MergeSorted(nonEmpty)
	if merged == nil || len(merged.Uids) == 0 {
		return nil, nil
	}

	if allowedUIDs == nil {
		return merged.Uids, nil
	}
	// Prune candidates against allowedUIDs BEFORE BatchGet row hydration!
	pruned := make([]uint64, 0, minInt(len(merged.Uids), len(allowedUIDs)))
	for _, u := range merged.Uids {
		if _, ok := allowedUIDs[u]; ok {
			pruned = append(pruned, u)
		}
	}
	return pruned, nil
}

// LookupIndexGeo executes geo queries (near, within, contains, intersects) directly on Flat Storage.
func (s *Store) LookupIndexGeo(ctx context.Context, ns uint32, rawAttr string, funcName string, args []string) ([]uint64, error) {
	return s.LookupIndexGeoWithFilter(ctx, ns, rawAttr, funcName, args, nil)
}

// LookupIndexGeoWithFilter executes concurrent S2 cell geo queries with optional pre-filtering.
func (s *Store) LookupIndexGeoWithFilter(ctx context.Context, ns uint32, rawAttr string, funcName string, args []string, allowedUIDs map[uint64]struct{}) ([]uint64, error) {
	tokens, qData, err := types.GetGeoTokens(&pb.SrcFunction{
		Name: funcName,
		Args: args,
	})
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, nil
	}
	tok.EncodeGeoTokens(tokens)

	readTs := s.readTimestamp(ctx)
	attrID := flat.PredicateToAttrID(rawAttr)
	cands, err := s.scanGeoCandidates(ctx, ns, attrID, tokens, readTs, allowedUIDs)
	if err != nil || len(cands) == 0 {
		return nil, err
	}

	// Exact verification against stored geometry using types.MatchGeo.
	vals, present, err := s.batchGetSingleAttrFromRow(ctx, ns, rawAttr, attrID, cands, readTs)
	if err != nil {
		return nil, err
	}
	out := make([]uint64, 0, len(cands))
	for i, uid := range cands {
		if !present[i] {
			continue
		}
		rawBytes, ok := vals[i].Value.([]byte)
		if !ok {
			continue
		}
		tv := pb.TaskValue{
			ValType: pb.Posting_ValType(vals[i].Tid),
			Val:     rawBytes,
		}
		if types.MatchGeo(&tv, qData) {
			out = append(out, uid)
		}
	}
	return out, nil
}

// LookupIndexGeoNear executes a concurrent S2 `near` query with optional pre-filtering,
// computing exact spherical great-circle distances (meters) directly from 16-byte inline
// Point index values with ZERO Node Row fetches (falling back to BatchGet only for legacy
// rows or non-Point geometries). Returns matches sorted nearest-first.
func (s *Store) LookupIndexGeoNear(ctx context.Context, ns uint32, rawAttr string, lon, lat, maxDistMeters float64, allowedUIDs map[uint64]struct{}) ([]GeoMatch, error) {
	if allowedUIDs != nil && len(allowedUIDs) == 0 {
		return nil, nil
	}
	ptArg := fmt.Sprintf("[%v, %v]", lon, lat)
	distArg := fmt.Sprintf("%f", maxDistMeters)
	tokens, qData, err := types.GetGeoTokens(&pb.SrcFunction{
		Name: "near",
		Args: []string{ptArg, distArg},
	})
	if err != nil {
		return nil, err
	}
	if len(tokens) == 0 {
		return nil, nil
	}
	tok.EncodeGeoTokens(tokens)

	readTs := s.readTimestamp(ctx)
	attrID := flat.PredicateToAttrID(rawAttr)

	// Pre-Filter fast path (<= 256 UIDs): skip S2 scan, single BatchGet + MatchGeo.
	if allowedUIDs != nil && len(allowedUIDs) <= geoPreFilterCutoff {
		cands := make([]uint64, 0, len(allowedUIDs))
		for u := range allowedUIDs {
			cands = append(cands, u)
		}
		sort.Slice(cands, func(i, j int) bool { return cands[i] < cands[j] })
		return s.verifyGeoNearFromRows(ctx, ns, rawAttr, attrID, cands, readTs, qData, lon, lat)
	}

	// Parallel S2 Cell scan WITH 16-byte inline Point coordinates (TiKV Write CF short_value).
	workers := len(tokens)
	if workers > geoScanConcurrency {
		workers = geoScanConcurrency
	}
	type cellChunk struct {
		uids []uint64
		vals [][]byte
	}
	chunks := make([]cellChunk, len(tokens))
	jobs := make(chan int, len(tokens))
	for i := range tokens {
		jobs <- i
	}
	close(jobs)

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			rTxn := s.db.NewTransactionAt(readTs, false)
			defer rTxn.Discard()
			for idx := range jobs {
				if ctx.Err() != nil {
					return
				}
				uids, vals, serr := s.engine.ScanIndexWithValues(ctx, rTxn, 0, ns, attrID, []byte(tokens[idx]))
				if serr != nil {
					errMu.Lock()
					if firstErr == nil {
						firstErr = serr
					}
					errMu.Unlock()
					return
				}
				chunks[idx] = cellChunk{uids: uids, vals: vals}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	// Deduplicate UIDs across overlapping S2 cells; compute exact Haversine inline with 0 row fetches!
	seen := make(map[uint64]struct{}, 256)
	var matches []GeoMatch
	var fallbackUIDs []uint64
	usedInline := false

	for _, ch := range chunks {
		for i, uid := range ch.uids {
			if _, dup := seen[uid]; dup {
				continue
			}
			if allowedUIDs != nil {
				if _, ok := allowedUIDs[uid]; !ok {
					continue
				}
			}
			seen[uid] = struct{}{}

			if pLon, pLat, okInline := decodeGeoPointIndexVal(ch.vals[i]); okInline {
				usedInline = true
				dist := haversineMeters(lon, lat, pLon, pLat)
				if dist <= maxDistMeters {
					matches = append(matches, GeoMatch{UID: uid, Distance: dist})
				}
			} else {
				fallbackUIDs = append(fallbackUIDs, uid)
			}
		}
	}

	if usedInline && len(fallbackUIDs) == 0 {
		GlobalMetrics.CoveringScansTotal.Add(1)
	}

	if len(fallbackUIDs) > 0 {
		sort.Slice(fallbackUIDs, func(i, j int) bool { return fallbackUIDs[i] < fallbackUIDs[j] })
		fbMatches, ferr := s.verifyGeoNearFromRows(ctx, ns, rawAttr, attrID, fallbackUIDs, readTs, qData, lon, lat)
		if ferr != nil {
			return nil, ferr
		}
		matches = append(matches, fbMatches...)
	}

	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Distance != matches[j].Distance {
			return matches[i].Distance < matches[j].Distance
		}
		return matches[i].UID < matches[j].UID
	})
	return matches, nil
}

func (s *Store) verifyGeoNearFromRows(ctx context.Context, ns uint32, rawAttr string, attrID uint32, cands []uint64, readTs uint64, qData *types.GeoQueryData, lon, lat float64) ([]GeoMatch, error) {
	vals, present, err := s.batchGetSingleAttrFromRow(ctx, ns, rawAttr, attrID, cands, readTs)
	if err != nil {
		return nil, err
	}
	matches := make([]GeoMatch, 0, len(cands))
	for i, uid := range cands {
		if !present[i] {
			continue
		}
		rawBytes, ok := vals[i].Value.([]byte)
		if !ok {
			continue
		}
		tv := pb.TaskValue{
			ValType: pb.Posting_ValType(vals[i].Tid),
			Val:     rawBytes,
		}
		if !types.MatchGeo(&tv, qData) {
			continue
		}
		dist := 0.0
		if pLon, pLat, okCoord := extractRepresentativeCoord(rawBytes); okCoord {
			dist = haversineMeters(lon, lat, pLon, pLat)
		}
		matches = append(matches, GeoMatch{UID: uid, Distance: dist})
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Distance != matches[j].Distance {
			return matches[i].Distance < matches[j].Distance
		}
		return matches[i].UID < matches[j].UID
	})
	return matches, nil
}

// LookupIndexVector executes HNSW vector similarity search directly on Flat Storage and computes
// exact similarity scores and distances for the returned candidates.
func (s *Store) LookupIndexVector(ctx context.Context, ns uint32, rawAttr string, queryVec []float32, topK int, ef int, distThreshold *float64, metric string) ([]VectorMatch, error) {
	return s.LookupIndexVectorWithFilter(ctx, ns, rawAttr, queryVec, topK, ef, distThreshold, metric, nil)
}

// LookupIndexVectorWithFilter executes hybrid Pre-Filtered vector similarity search:
//   - When `allowedUIDs` is small (<= max(topK*4, 64)), runs a single-RPC exact brute-force
//     BatchGet + exact scoring (100% recall, 0 HNSW graph hops).
//   - Otherwise runs HNSW backed by the process-wide SharedVectorCache with `allowedUIDs`
//     pushed directly into HNSW's SearchFilter for true Pre-Filtered ANN traversal.
func (s *Store) LookupIndexVectorWithFilter(ctx context.Context, ns uint32, rawAttr string, queryVec []float32, topK int, ef int, distThreshold *float64, metric string, allowedUIDs map[uint64]struct{}) ([]VectorMatch, error) {
	if len(queryVec) == 0 || topK <= 0 {
		return nil, nil
	}
	if allowedUIDs != nil && len(allowedUIDs) == 0 {
		return nil, nil
	}

	readTs := s.readTimestamp(ctx)
	var uniq []uint64

	// Hybrid Exact Brute-Force fast path for selective pre-filters (Qdrant/Milvus strategy).
	exactCutoff := topK * 4
	if exactCutoff < 64 {
		exactCutoff = 64
	}
	if allowedUIDs != nil && len(allowedUIDs) <= exactCutoff {
		uniq = make([]uint64, 0, len(allowedUIDs))
		for u := range allowedUIDs {
			uniq = append(uniq, u)
		}
		sort.Slice(uniq, func(i, j int) bool { return uniq[i] < uniq[j] })
	} else {
		fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
		specs, err := schema.State().FactoryCreateSpec(ctx, fullAttr)
		if err != nil || len(specs) == 0 {
			return nil, err
		}
		viCache := DefaultVectorCache().Wrap(worker.NewFlatViCache(readTs))
		qc := hnsw.NewQueryCache(viCache, readTs)

		indexer, err := specs[0].CreateIndex(fullAttr)
		if err != nil {
			return nil, err
		}

		filterFn := index.AcceptAll[float32]
		if allowedUIDs != nil {
			filterFn = func(_, _ []float32, uid uint64) bool {
				_, ok := allowedUIDs[uid]
				return ok
			}
		}

		var nnUids []uint64
		opts := index.VectorIndexOptions[float32]{
			Filter:            filterFn,
			EfOverride:        ef,
			DistanceThreshold: distThreshold,
		}
		hasOpts := ef > 0 || distThreshold != nil || allowedUIDs != nil
		if o, ok := indexer.(index.OptionalSearchOptions[float32]); ok && hasOpts {
			nnUids, err = o.SearchWithOptions(ctx, qc, queryVec, topK, opts)
		} else {
			nnUids, err = indexer.Search(ctx, qc, queryVec, topK, filterFn)
		}
		if err != nil {
			if strings.Contains(err.Error(), hnsw.EmptyHNSWTreeError+": "+badger.ErrKeyNotFound.Error()) {
				return nil, nil
			}
			return nil, err
		}
		if len(nnUids) == 0 {
			return nil, nil
		}

		// Deduplicate and sort for BatchGet.
		sort.Slice(nnUids, func(i, j int) bool { return nnUids[i] < nnUids[j] })
		uniq = nnUids[:0]
		for _, u := range nnUids {
			if len(uniq) == 0 || uniq[len(uniq)-1] != u {
				uniq = append(uniq, u)
			}
		}
	}

	attrID := flat.PredicateToAttrID(rawAttr)
	vals, present, err := s.batchGetSingleAttr(ctx, ns, attrID, uniq, readTs)
	if err != nil {
		return nil, err
	}

	matches := make([]VectorMatch, 0, len(uniq))
	mLower := strings.ToLower(metric)
	for i, uid := range uniq {
		if !present[i] {
			continue
		}
		vecBytes, ok := vals[i].Value.([]byte)
		if !ok {
			continue
		}
		candVec := types.BytesAsFloatArray(vecBytes)
		dist, score := computeVectorMetric(queryVec, candVec, mLower)
		if distThreshold != nil && dist > *distThreshold {
			continue
		}
		matches = append(matches, VectorMatch{
			UID:      uid,
			Score:    score,
			Distance: dist,
		})
	}
	sort.Slice(matches, func(i, j int) bool {
		if matches[i].Distance != matches[j].Distance {
			return matches[i].Distance < matches[j].Distance
		}
		return matches[i].UID < matches[j].UID
	})
	if topK > 0 && len(matches) > topK {
		matches = matches[:topK]
	}
	return matches, nil
}

func computeVectorMetric(a, b []float32, metric string) (dist float64, score float64) {
	n := len(a)
	if len(b) < n {
		n = len(b)
	}
	if n == 0 {
		return 0, 0
	}
	switch metric {
	case "euclidean", "l2":
		var sumSq float64
		for i := 0; i < n; i++ {
			d := float64(a[i]) - float64(b[i])
			sumSq += d * d
		}
		dist = math.Sqrt(sumSq)
		score = 1.0 / (1.0 + dist)
		return dist, score
	case "dotproduct", "dot":
		var dot float64
		for i := 0; i < n; i++ {
			dot += float64(a[i]) * float64(b[i])
		}
		return -dot, dot
	default: // cosine
		var dot, na, nb float64
		for i := 0; i < n; i++ {
			fa, fb := float64(a[i]), float64(b[i])
			dot += fa * fb
			na += fa * fa
			nb += fb * fb
		}
		if na == 0 || nb == 0 {
			return 1.0, 0.0
		}
		cosSim := dot / (math.Sqrt(na) * math.Sqrt(nb))
		return 1.0 - cosSim, cosSim
	}
}

// LookupIndexHas returns all sorted UIDs that have at least one value (or outgoing edge) for rawAttr.
func (s *Store) LookupIndexHas(ctx context.Context, ns uint32, rawAttr string, isEdge bool) ([]uint64, error) {
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	attrID := flat.PredicateToAttrID(rawAttr)
	if isEdge {
		prefix := make([]byte, 11)
		binary.BigEndian.PutUint16(prefix[0:2], 0)
		binary.BigEndian.PutUint32(prefix[2:6], ns)
		prefix[6] = flat.KeyTypeEdge
		binary.BigEndian.PutUint32(prefix[7:11], attrID)

		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: false,
			KeyOnly:        true,
		})
		defer it.Close()

		var uids []uint64
		var lastUID uint64
		for it.Seek(prefix); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) < 19 || !bytes.HasPrefix(k, prefix) {
				break
			}
			uid := binary.BigEndian.Uint64(k[11:19])
			if uid != lastUID {
				uids = append(uids, uid)
				lastUID = uid
			}
		}
		return uids, nil
	}

	// Scalar predicate: scan packed Node Row KVs for the owning type and check attrID presence.
	typeName := inferTypeNameFromAttr(rawAttr)
	if typeName == "" {
		return nil, nil
	}
	prefix := flat.NodeTypePrefix(0, ns, flat.TypeNameToTypeID(typeName))
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: true,
		PrefetchSize:   1000,
	})
	defer it.Close()

	var uids []uint64
	for it.Seek(prefix); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
			break
		}
		raw, err := it.Item().ValueCopy(nil)
		if err != nil {
			continue
		}
		if _, _, found := flat.ExtractRowField(raw, attrID); found {
			uids = append(uids, binary.BigEndian.Uint64(k[11:19]))
		}
	}
	return uids, nil
}

// ScanEdgeSourcesMatchingTargets performs a single KeyOnly prefix scan over all edges of rawAttr
// and returns sorted unique source UIDs whose target UID is in targets.
func (s *Store) ScanEdgeSourcesMatchingTargets(ctx context.Context, ns uint32, rawAttr string, targets map[uint64]struct{}) ([]uint64, error) {
	if len(targets) == 0 {
		return nil, nil
	}
	readTs := s.readTimestamp(ctx)
	rTxn := s.db.NewTransactionAt(readTs, false)
	defer rTxn.Discard()

	attrID := flat.PredicateToAttrID(rawAttr)
	prefix := make([]byte, 11)
	binary.BigEndian.PutUint16(prefix[0:2], 0)
	binary.BigEndian.PutUint32(prefix[2:6], ns)
	prefix[6] = flat.KeyTypeEdge
	binary.BigEndian.PutUint32(prefix[7:11], attrID)

	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
	})
	defer it.Close()

	var uids []uint64
	var lastUID uint64
	for it.Seek(prefix); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < 27 || !bytes.HasPrefix(k, prefix) {
			break
		}
		fromUID := binary.BigEndian.Uint64(k[11:19])
		toUID := binary.BigEndian.Uint64(k[19:27])
		if _, ok := targets[toUID]; ok && fromUID != lastUID {
			uids = append(uids, fromUID)
			lastUID = fromUID
		}
	}
	return uids, nil
}

// CheckPassword filters candidate UIDs to those whose stored password hash matches plainPwd.
func (s *Store) CheckPassword(ctx context.Context, ns uint32, rawAttr string, candidateUIDs []uint64, plainPwd string) ([]uint64, error) {
	if len(candidateUIDs) == 0 {
		return nil, nil
	}
	readTs := s.readTimestamp(ctx)
	attrID := flat.PredicateToAttrID(rawAttr)
	vals, present, err := s.batchGetSingleAttrFromRow(ctx, ns, rawAttr, attrID, candidateUIDs, readTs)
	if err != nil {
		return nil, err
	}
	out := make([]uint64, 0)
	for i, uid := range candidateUIDs {
		if !present[i] {
			continue
		}
		hashBytes, ok := vals[i].Value.([]byte)
		if !ok {
			continue
		}
		if err := types.VerifyPassword(plainPwd, string(hashBytes)); err == nil {
			out = append(out, uid)
		}
	}
	return out, nil
}

// LevenshteinDistance computes the edit distance between two rune slices.
func LevenshteinDistance(a, b string) int {
	ra, rb := []rune(a), []rune(b)
	la, lb := len(ra), len(rb)
	if la == 0 {
		return lb
	}
	if lb == 0 {
		return la
	}
	prev := make([]int, lb+1)
	cur := make([]int, lb+1)
	for j := 0; j <= lb; j++ {
		prev[j] = j
	}
	for i := 1; i <= la; i++ {
		cur[0] = i
		for j := 1; j <= lb; j++ {
			cost := 1
			if ra[i-1] == rb[j-1] {
				cost = 0
			}
			del := prev[j] + 1
			ins := cur[j-1] + 1
			sub := prev[j-1] + cost
			m := del
			if ins < m {
				m = ins
			}
			if sub < m {
				m = sub
			}
			cur[j] = m
		}
		prev, cur = cur, prev
	}
	return prev[lb]
}
