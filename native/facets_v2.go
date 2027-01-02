package native

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sort"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"

	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/types/facets"
	"github.com/wisdomatom/stateless-graph/x"
)

const (
	// facetV2Magic identifies compact native binary Facet V2 payloads.
	// Legacy protobuf pb.Facets starts with field 1 wire-type 2 tag (0x0A), so 0xF2 never collides.
	facetV2Magic byte = 0xF2

	facetValInt      byte = 1
	facetValFloat    byte = 2
	facetValBool     byte = 3
	facetValDatetime byte = 4
	facetValString   byte = 5
)

// FacetIndexAttrID computes the deterministic 32-bit AttrID for an opt-in indexed edge facet.
func FacetIndexAttrID(edgeAttr, facetName string) uint32 {
	return flat.PredicateToAttrID(edgeAttr + "@" + facetName)
}

// EncodeFacetsMap encodes a map of facet key -> Go value directly into compact native Facet V2 binary
// bytes without string formatting, DQL lexing, or dgo protobuf allocations.
func EncodeFacetsMap(fMap map[string]any) ([]byte, error) {
	if len(fMap) == 0 {
		return nil, nil
	}
	keys := make([]string, 0, len(fMap))
	for k, v := range fMap {
		if k != "" && v != nil {
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, nil
	}
	sort.Strings(keys)

	var buf []byte
	buf = append(buf, facetV2Magic)
	var tmp [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(tmp[:], uint64(len(keys)))
	buf = append(buf, tmp[:n]...)

	for _, k := range keys {
		if len(k) > 255 {
			return nil, errors.Errorf("native: facet key %q exceeds 255 bytes", k)
		}
		buf = append(buf, byte(len(k)))
		buf = append(buf, k...)

		v := normalizeFacetVal(fMap[k])
		switch tv := v.(type) {
		case int64:
			buf = append(buf, facetValInt)
			var b8 [8]byte
			binary.BigEndian.PutUint64(b8[:], uint64(tv))
			buf = append(buf, b8[:]...)
		case float64:
			buf = append(buf, facetValFloat)
			var b8 [8]byte
			binary.BigEndian.PutUint64(b8[:], math.Float64bits(tv))
			buf = append(buf, b8[:]...)
		case bool:
			buf = append(buf, facetValBool)
			if tv {
				buf = append(buf, 1)
			} else {
				buf = append(buf, 0)
			}
		case time.Time:
			buf = append(buf, facetValDatetime)
			var b8 [8]byte
			binary.BigEndian.PutUint64(b8[:], uint64(tv.UTC().UnixNano()))
			buf = append(buf, b8[:]...)
		case string:
			buf = append(buf, facetValString)
			sn := binary.PutUvarint(tmp[:], uint64(len(tv)))
			buf = append(buf, tmp[:sn]...)
			buf = append(buf, tv...)
		}
	}
	return buf, nil
}

// EncodeFloatFacet encodes a single float64 edge facet directly in Facet V2 binary format.
func EncodeFloatFacet(key string, val float64) []byte {
	if key == "" || len(key) > 255 {
		return nil
	}
	buf := make([]byte, 0, 3+len(key)+9)
	buf = append(buf, facetV2Magic, 1, byte(len(key)))
	buf = append(buf, key...)
	buf = append(buf, facetValFloat)
	var b8 [8]byte
	binary.BigEndian.PutUint64(b8[:], math.Float64bits(val))
	buf = append(buf, b8[:]...)
	return buf
}

func normalizeFacetVal(v any) any {
	switch tv := v.(type) {
	case int:
		return int64(tv)
	case int32:
		return int64(tv)
	case int64:
		return tv
	case uint:
		return int64(tv)
	case uint32:
		return int64(tv)
	case uint64:
		return int64(tv)
	case float32:
		return float64(tv)
	case float64:
		return tv
	case bool:
		return tv
	case time.Time:
		return tv.UTC()
	case string:
		// Attempt RFC3339 datetime parse only if it looks like an ISO timestamp ("YYYY-MM-DDT...")
		if len(tv) >= 20 && tv[4] == '-' && tv[7] == '-' && (tv[10] == 'T' || tv[10] == ' ') {
			if parsed, err := time.Parse(time.RFC3339Nano, tv); err == nil {
				return parsed.UTC()
			}
			if parsed, err := time.Parse(time.RFC3339, tv); err == nil {
				return parsed.UTC()
			}
		}
		return tv
	default:
		return ""
	}
}

// DecodeFacetsBytes decodes a Facet V2 binary buffer (or legacy protobuf pb.Facets fallback)
// into a map[string]any with native Go values (int, float64, bool, time.Time, string).
func DecodeFacetsBytes(raw []byte) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	if raw[0] != facetV2Magic {
		return decodeLegacyProtoFacets(raw)
	}
	pos := 1
	count, n := binary.Uvarint(raw[pos:])
	if n <= 0 {
		return nil
	}
	pos += n
	res := make(map[string]any, int(count))
	for i := uint64(0); i < count && pos < len(raw); i++ {
		kLen := int(raw[pos])
		pos++
		if pos+kLen+1 > len(raw) {
			break
		}
		key := string(raw[pos : pos+kLen])
		pos += kLen
		vType := raw[pos]
		pos++

		switch vType {
		case facetValInt:
			if pos+8 > len(raw) {
				return res
			}
			iv := int64(binary.BigEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			res[key] = int(iv)
		case facetValFloat:
			if pos+8 > len(raw) {
				return res
			}
			fv := math.Float64frombits(binary.BigEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			res[key] = fv
		case facetValBool:
			if pos+1 > len(raw) {
				return res
			}
			res[key] = raw[pos] != 0
			pos++
		case facetValDatetime:
			if pos+8 > len(raw) {
				return res
			}
			ns := int64(binary.BigEndian.Uint64(raw[pos : pos+8]))
			pos += 8
			res[key] = time.Unix(0, ns).UTC()
		case facetValString:
			sLen, sn := binary.Uvarint(raw[pos:])
			if sn <= 0 || pos+sn+int(sLen) > len(raw) {
				return res
			}
			pos += sn
			res[key] = string(raw[pos : pos+int(sLen)])
			pos += int(sLen)
		default:
			return res
		}
	}
	return res
}

func decodeLegacyProtoFacets(raw []byte) map[string]any {
	var fl pb.Facets
	if err := proto.Unmarshal(raw, &fl); err != nil || len(fl.Facets) == 0 {
		return nil
	}
	res := make(map[string]any, len(fl.Facets))
	for _, f := range fl.Facets {
		if f == nil {
			continue
		}
		v, err := facets.ValFor(f)
		if err != nil || v.Value == nil {
			res[f.Key] = string(f.Value)
			continue
		}
		if iv, ok := v.Value.(int64); ok {
			res[f.Key] = int(iv)
		} else {
			res[f.Key] = v.Value
		}
	}
	return res
}

// encodeFacetIndexKey builds an order-preserving KeyOnly secondary index entry for an edge facet:
// [IndexAttrPrefix(0, ns, facetAttrID)(11B) || OrderPreservingTuple(val)(M B) || FromUID(8B BE) || ToUID(8B BE)]
func encodeFacetIndexKey(ns uint32, facetAttrID uint32, val any, fromUID, toUID uint64) ([]byte, error) {
	norm := normalizeFacetVal(val)
	tupleBytes, err := flat.EncodeCompositeTuple([]any{norm})
	if err != nil {
		return nil, err
	}
	attrPrefix := flat.IndexAttrPrefix(0, ns, facetAttrID)
	key := make([]byte, 0, len(attrPrefix)+len(tupleBytes)+16)
	key = append(key, attrPrefix...)
	key = append(key, tupleBytes...)
	var tail [16]byte
	binary.BigEndian.PutUint64(tail[0:8], fromUID)
	binary.BigEndian.PutUint64(tail[8:16], toUID)
	key = append(key, tail[:]...)
	return key, nil
}

func (t *Txn) readExistingEdgeFacets(shardID uint16, attrID uint32, fromUID, toUID uint64) (map[string]any, bool, error) {
	edgeKey := flat.EncodeEdgeKey(shardID, t.ns, attrID, fromUID, toUID)
	item, err := t.kvTxn.Get(edgeKey)
	if err != nil {
		if err == x.ErrKeyNotFound {
			return nil, false, nil
		}
		return nil, false, err
	}
	var raw []byte
	if err := item.Value(func(val []byte) error {
		if len(val) > 0 {
			raw = append([]byte(nil), val...)
		}
		return nil
	}); err != nil {
		return nil, false, err
	}
	return DecodeFacetsBytes(raw), true, nil
}

func (t *Txn) deleteFacetIndexEntries(edgeAttr string, fromUID, toUID uint64, oldFacets map[string]any, indexedFacets []string) error {
	if len(oldFacets) == 0 || len(indexedFacets) == 0 {
		return nil
	}
	for _, fn := range indexedFacets {
		oldVal, ok := oldFacets[fn]
		if !ok || oldVal == nil {
			continue
		}
		fAttrID := FacetIndexAttrID(edgeAttr, fn)
		k, err := encodeFacetIndexKey(t.ns, fAttrID, oldVal, fromUID, toUID)
		if err != nil {
			continue
		}
		if err := t.kvTxn.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (t *Txn) writeFacetIndexEntries(edgeAttr string, fromUID, toUID uint64, newFacets map[string]any, indexedFacets []string) error {
	if len(newFacets) == 0 || len(indexedFacets) == 0 {
		return nil
	}
	for _, fn := range indexedFacets {
		val, ok := newFacets[fn]
		if !ok || val == nil {
			continue
		}
		fAttrID := FacetIndexAttrID(edgeAttr, fn)
		k, err := encodeFacetIndexKey(t.ns, fAttrID, val, fromUID, toUID)
		if err != nil {
			return err
		}
		if err := t.kvTxn.Set(k, nil); err != nil {
			return err
		}
	}
	return nil
}

// SetEdgeWithFacets writes a directed edge (+ reverse edge if configured) with Facet V2 encoding
// and atomically maintains any opt-in secondary facet indexes declared in `indexedFacets`.
// When `len(indexedFacets) == 0` (the default), it performs ZERO pre-reads.
func (t *Txn) SetEdgeWithFacets(
	ctx context.Context,
	bctx *BatchWriteContext,
	fromUID, toUID uint64,
	rawAttr string,
	fMap map[string]any,
	indexedFacets []string,
) error {
	meta, err := bctx.getMeta(ctx, rawAttr)
	if err != nil {
		return err
	}
	shardID := flat.CalculateShardID(fromUID, 0)

	if len(indexedFacets) > 0 {
		oldMap, existed, rerr := t.readExistingEdgeFacets(shardID, meta.attrID, fromUID, toUID)
		if rerr != nil {
			return rerr
		}
		if existed {
			if err := t.deleteFacetIndexEntries(rawAttr, fromUID, toUID, oldMap, indexedFacets); err != nil {
				return err
			}
		}
	}

	facetBytes, err := EncodeFacetsMap(fMap)
	if err != nil {
		return err
	}
	if err := t.store.engine.AddEdge(t.kvTxn, shardID, t.ns, meta.attrID, fromUID, toUID, facetBytes); err != nil {
		return err
	}
	if meta.isReversed {
		revShard := flat.CalculateShardID(toUID, 0)
		if err := t.store.engine.AddReverseEdge(t.kvTxn, revShard, t.ns, meta.attrID, toUID, fromUID, facetBytes); err != nil {
			return err
		}
	}
	return t.writeFacetIndexEntries(rawAttr, fromUID, toUID, fMap, indexedFacets)
}

// UpdateEdgeFacets performs a partial patch/merge of facets on an existing edge `(fromUID, toUID)`.
// Keys with `nil` values in `patchMap` are removed; unspecified keys are preserved; indexed facets are updated.
func (t *Txn) UpdateEdgeFacets(
	ctx context.Context,
	bctx *BatchWriteContext,
	fromUID, toUID uint64,
	rawAttr string,
	patchMap map[string]any,
	indexedFacets []string,
) (map[string]any, bool, error) {
	meta, err := bctx.getMeta(ctx, rawAttr)
	if err != nil {
		return nil, false, err
	}
	shardID := flat.CalculateShardID(fromUID, 0)
	oldMap, existed, err := t.readExistingEdgeFacets(shardID, meta.attrID, fromUID, toUID)
	if err != nil || !existed {
		return nil, existed, err
	}

	if err := t.deleteFacetIndexEntries(rawAttr, fromUID, toUID, oldMap, indexedFacets); err != nil {
		return nil, false, err
	}

	merged := make(map[string]any, len(oldMap)+len(patchMap))
	for k, v := range oldMap {
		merged[k] = v
	}
	for k, v := range patchMap {
		if v == nil {
			delete(merged, k)
		} else {
			merged[k] = v
		}
	}

	facetBytes, err := EncodeFacetsMap(merged)
	if err != nil {
		return nil, false, err
	}
	if err := t.store.engine.AddEdge(t.kvTxn, shardID, t.ns, meta.attrID, fromUID, toUID, facetBytes); err != nil {
		return nil, false, err
	}
	if meta.isReversed {
		revShard := flat.CalculateShardID(toUID, 0)
		if err := t.store.engine.AddReverseEdge(t.kvTxn, revShard, t.ns, meta.attrID, toUID, fromUID, facetBytes); err != nil {
			return nil, false, err
		}
	}
	if err := t.writeFacetIndexEntries(rawAttr, fromUID, toUID, merged, indexedFacets); err != nil {
		return nil, false, err
	}
	return merged, true, nil
}

// DeleteEdgeWithFacets deletes a directed edge (+ reverse edge) and cleans up any indexed facets.
func (t *Txn) DeleteEdgeWithFacets(
	ctx context.Context,
	bctx *BatchWriteContext,
	fromUID, toUID uint64,
	rawAttr string,
	indexedFacets []string,
) error {
	meta, err := bctx.getMeta(ctx, rawAttr)
	if err != nil {
		return err
	}
	shardID := flat.CalculateShardID(fromUID, 0)
	if len(indexedFacets) > 0 {
		oldMap, existed, rerr := t.readExistingEdgeFacets(shardID, meta.attrID, fromUID, toUID)
		if rerr != nil {
			return rerr
		}
		if existed {
			if err := t.deleteFacetIndexEntries(rawAttr, fromUID, toUID, oldMap, indexedFacets); err != nil {
				return err
			}
		}
	}
	return t.DeleteEdge(ctx, bctx, fromUID, toUID, rawAttr)
}

// DeleteAllOutEdgesWithFacets deletes all outgoing edges of rawAttr from fromUID, cleaning up any indexed facets.
func (t *Txn) DeleteAllOutEdgesWithFacets(
	ctx context.Context,
	bctx *BatchWriteContext,
	fromUID uint64,
	rawAttr string,
	indexedFacets []string,
) ([]uint64, error) {
	if len(indexedFacets) == 0 {
		return t.DeleteAllOutEdges(ctx, bctx, fromUID, rawAttr)
	}
	meta, err := bctx.getMeta(ctx, rawAttr)
	if err != nil {
		return nil, err
	}
	shardID := flat.CalculateShardID(fromUID, 0)
	it, err := t.store.engine.ScanOutEdges(t.kvTxn, shardID, t.ns, meta.attrID, fromUID)
	if err != nil {
		return nil, err
	}
	type edgeRec struct {
		toUID  uint64
		facets map[string]any
	}
	var recs []edgeRec
	for it.Next() {
		ent := it.Entry()
		recs = append(recs, edgeRec{toUID: ent.ToUID, facets: DecodeFacetsBytes(ent.Facets)})
	}
	it.Close()

	toUIDs := make([]uint64, 0, len(recs))
	for _, r := range recs {
		toUIDs = append(toUIDs, r.toUID)
		if err := t.deleteFacetIndexEntries(rawAttr, fromUID, r.toUID, r.facets, indexedFacets); err != nil {
			return nil, err
		}
		if err := t.store.engine.DeleteEdge(t.kvTxn, shardID, t.ns, meta.attrID, fromUID, r.toUID); err != nil {
			return nil, err
		}
		if meta.isReversed {
			if err := t.store.engine.DeleteReverseEdge(t.kvTxn, flat.CalculateShardID(r.toUID, 0), t.ns, meta.attrID, r.toUID, fromUID); err != nil {
				return nil, err
			}
		}
	}
	return toUIDs, nil
}

// DeleteAllInEdgesWithFacets deletes all incoming edges of rawAttr pointing to toUID
// (using the physical reverse edge index), cleaning up forward edges, reverse edges,
// and any indexed facets within the current transaction.
func (t *Txn) DeleteAllInEdgesWithFacets(
	ctx context.Context,
	bctx *BatchWriteContext,
	toUID uint64,
	rawAttr string,
	indexedFacets []string,
) ([]uint64, error) {
	meta, err := bctx.getMeta(ctx, rawAttr)
	if err != nil {
		return nil, err
	}
	if !meta.isReversed {
		return nil, nil
	}
	revShard := flat.CalculateShardID(toUID, 0)
	type inEdgeRec struct {
		fromUID uint64
		facets  map[string]any
	}
	var recs []inEdgeRec
	if len(indexedFacets) > 0 {
		it, err := t.store.engine.ScanInEdges(t.kvTxn, revShard, t.ns, meta.attrID, toUID)
		if err != nil {
			return nil, err
		}
		for it.Next() {
			ent := it.Entry()
			// In ReverseKey(toUID, fromUID), ent.ToUID holds the source node fromUID.
			recs = append(recs, inEdgeRec{fromUID: ent.ToUID, facets: DecodeFacetsBytes(ent.Facets)})
		}
		it.Close()
	} else {
		it, err := t.store.engine.ScanInEdgesKeyOnly(t.kvTxn, revShard, t.ns, meta.attrID, toUID, 0)
		if err != nil {
			return nil, err
		}
		for it.Next() {
			ent := it.Entry()
			recs = append(recs, inEdgeRec{fromUID: ent.ToUID})
		}
		it.Close()
	}

	fromUIDs := make([]uint64, 0, len(recs))
	for _, r := range recs {
		fromUIDs = append(fromUIDs, r.fromUID)
		if len(indexedFacets) > 0 {
			if err := t.deleteFacetIndexEntries(rawAttr, r.fromUID, toUID, r.facets, indexedFacets); err != nil {
				return nil, err
			}
		}
		if err := t.store.engine.DeleteEdge(t.kvTxn, flat.CalculateShardID(r.fromUID, 0), t.ns, meta.attrID, r.fromUID, toUID); err != nil {
			return nil, err
		}
		if err := t.store.engine.DeleteReverseEdge(t.kvTxn, revShard, t.ns, meta.attrID, toUID, r.fromUID); err != nil {
			return nil, err
		}
	}
	return fromUIDs, nil
}

// LookupFacetIndex queries an opt-in indexed edge facet in O(log E + K) using a pure KeyOnly
// TiKV scan, returning sorted deduplicated source FromUIDs.
// Supported ops: "eq", "in", "gt", "ge", "lt", "le", "between", "range_gt_lt", "range_gt_le", "range_ge_lt".
func (s *Store) LookupFacetIndex(
	ctx context.Context,
	ns uint32,
	edgeAttr, facetName, op string,
	val1, val2 any,
) ([]uint64, error) {
	return s.LookupFacetIndexLimit(ctx, ns, edgeAttr, facetName, op, val1, val2, 0)
}

// LookupFacetIndexLimit is like LookupFacetIndex, but when limit > 0 stops scanning
// as soon as `limit` distinct source FromUIDs have been collected (O(log E + limit)).
func (s *Store) LookupFacetIndexLimit(
	ctx context.Context,
	ns uint32,
	edgeAttr, facetName, op string,
	val1, val2 any,
	limit int,
) ([]uint64, error) {
	fAttrID := FacetIndexAttrID(edgeAttr, facetName)
	attrPrefix := flat.IndexAttrPrefix(0, ns, fAttrID)

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	var uids []uint64
	var seen map[uint64]struct{}
	if limit > 0 {
		uids = make([]uint64, 0, limit)
		seen = make(map[uint64]struct{}, limit)
	}
	addUID := func(u uint64) bool {
		if seen != nil {
			if _, ok := seen[u]; ok {
				return false
			}
			seen[u] = struct{}{}
			uids = append(uids, u)
			return len(uids) >= limit
		}
		uids = append(uids, u)
		return false
	}

	prefetchExact := 512
	prefetchRange := 2048
	if limit > 0 {
		if p := limit * 4; p < prefetchExact {
			if p < 64 {
				p = 64
			}
			prefetchExact = p
			prefetchRange = p
		}
	}

	scanExactTuple := func(v any) error {
		if limit > 0 && len(uids) >= limit {
			return nil
		}
		tup, err := flat.EncodeCompositeTuple([]any{normalizeFacetVal(v)})
		if err != nil {
			return err
		}
		pfx := make([]byte, 0, len(attrPrefix)+len(tup))
		pfx = append(pfx, attrPrefix...)
		pfx = append(pfx, tup...)
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         pfx,
			PrefetchValues: false,
			PrefetchSize:   prefetchExact,
			KeyOnly:        true,
		})
		defer it.Close()
		for it.Seek(pfx); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) != len(pfx)+16 || !bytes.HasPrefix(k, pfx) {
				break
			}
			if addUID(binary.BigEndian.Uint64(k[len(k)-16 : len(k)-8])) {
				break
			}
		}
		return nil
	}

	switch op {
	case "eq":
		if err := scanExactTuple(val1); err != nil {
			return nil, err
		}

	case "in":
		switch arr := val1.(type) {
		case []any:
			for _, item := range arr {
				if err := scanExactTuple(item); err != nil {
					return nil, err
				}
			}
		case []string:
			for _, item := range arr {
				if err := scanExactTuple(item); err != nil {
					return nil, err
				}
			}
		default:
			if err := scanExactTuple(val1); err != nil {
				return nil, err
			}
		}

	case "gt", "ge", "lt", "le", "between", "range_gt_lt", "range_gt_le", "range_ge_lt":
		var loTuple, hiTuple []byte
		var minIncl, maxIncl bool
		var err error

		switch op {
		case "gt":
			loTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val1)})
			minIncl = false
		case "ge":
			loTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val1)})
			minIncl = true
		case "lt":
			hiTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val1)})
			maxIncl = false
		case "le":
			hiTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val1)})
			maxIncl = true
		case "between", "range_gt_lt", "range_gt_le", "range_ge_lt":
			loTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val1)})
			if err == nil {
				hiTuple, err = flat.EncodeCompositeTuple([]any{normalizeFacetVal(val2)})
			}
			minIncl = op == "between" || op == "range_ge_lt"
			maxIncl = op == "between" || op == "range_gt_le"
		}
		if err != nil {
			return nil, err
		}

		seekKey := attrPrefix
		if loTuple != nil {
			bound := make([]byte, 0, len(attrPrefix)+len(loTuple))
			bound = append(bound, attrPrefix...)
			bound = append(bound, loTuple...)
			if minIncl {
				seekKey = bound
			} else {
				seekKey = prefixUpperBound(bound)
			}
		}

		var hiBound []byte
		if hiTuple != nil {
			hiBound = make([]byte, 0, len(attrPrefix)+len(hiTuple))
			hiBound = append(hiBound, attrPrefix...)
			hiBound = append(hiBound, hiTuple...)
		}

		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         attrPrefix,
			PrefetchValues: false,
			PrefetchSize:   prefetchRange,
			KeyOnly:        true,
		})
		defer it.Close()

		steps := 0
		for it.Seek(seekKey); it.Valid(); it.Next() {
			steps++
			if steps&1023 == 0 && ctx.Err() != nil {
				return nil, ctx.Err()
			}
			k := it.Item().Key()
			if len(k) < len(attrPrefix)+17 || !bytes.HasPrefix(k, attrPrefix) {
				break
			}
			keyTuplePrefix := k[:len(k)-16]
			if hiBound != nil {
				cmp := bytes.Compare(keyTuplePrefix, hiBound)
				if cmp > 0 || (cmp == 0 && !maxIncl) {
					break
				}
			}
			if addUID(binary.BigEndian.Uint64(k[len(k)-16 : len(k)-8])) {
				break
			}
		}

	default:
		return nil, errors.Errorf("native: unsupported facet index op %q", op)
	}

	if len(uids) <= 1 {
		return uids, nil
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	uniq := uids[:1]
	for _, u := range uids[1:] {
		if u != uniq[len(uniq)-1] {
			uniq = append(uniq, u)
		}
	}
	return uniq, nil
}
