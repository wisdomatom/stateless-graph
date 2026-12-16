package native

import (
	"bytes"
	"context"
	"encoding/binary"
	"sort"
	"sync"

	"github.com/pkg/errors"

	"github.com/wisdomatom/stateless-graph/algo"
	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/tok"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

// ErrScanBudgetExceeded is returned when an unindexed streaming scan exceeds
// the configured MaxUnindexedScanRows budget (> 0).
var ErrScanBudgetExceeded = errors.New("native: unindexed scan exceeded max_unindexed_scan_rows budget")

// LookupUnique resolves a single UID for an `@uni` predicate via a direct single-key
// TiKV PointGet on KeyTypeUnique (avoiding range Scan iterator overhead).
func (s *Store) LookupUnique(ctx context.Context, ns uint32, rawAttr string, value any) (uint64, bool, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	su, ok := schema.State().Get(ctx, fullAttr)
	if !ok {
		return 0, false, errors.Errorf("native: schema not found for %s", rawAttr)
	}
	var eqTok tok.Tokenizer
	for _, tname := range su.Tokenizer {
		tk, has := tok.GetTokenizer(tname)
		if !has {
			continue
		}
		if tname == "exact" {
			eqTok = tk
			break
		}
		if tname == "hash" && eqTok == nil {
			eqTok = tk
		} else if eqTok == nil {
			eqTok = tk
		}
	}
	if eqTok == nil {
		return 0, false, nil
	}
	typedVal, err := toTypedVal(value, types.TypeID(su.ValueType))
	if err != nil {
		return 0, false, err
	}
	toks, err := tok.BuildTokens(typedVal.Value, eqTok)
	if err != nil || len(toks) == 0 {
		return 0, false, err
	}
	attrID := flat.PredicateToAttrID(rawAttr)
	key := flat.EncodeUniqueKey(0, ns, attrID, []byte(toks[0]))

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	item, err := rTxn.Get(key)
	if err != nil {
		if err == x.ErrKeyNotFound {
			return 0, false, nil
		}
		return 0, false, err
	}
	var uid uint64
	var valid bool
	err = item.Value(func(val []byte) error {
		if len(val) == 8 {
			uid = binary.BigEndian.Uint64(val)
			valid = true
		}
		return nil
	})
	if err != nil {
		return 0, false, err
	}
	return uid, valid, nil
}

// LookupIndexPrefix performs a prefix range scan on an `@index(exact)` string predicate
// (e.g. for `^prefix` regex queries) using 1 TiKV prefix scan and 0 full-table scans.
func (s *Store) LookupIndexPrefix(ctx context.Context, ns uint32, rawAttr string, prefix string, afterUID uint64, limit int) ([]uint64, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	if !schema.State().HasTokenizer(ctx, tok.IdentExact, fullAttr) {
		return nil, errors.Errorf("native: attribute %s does not have exact index for prefix scan", rawAttr)
	}
	attrID := flat.PredicateToAttrID(rawAttr)
	attrPrefix := flat.IndexAttrPrefix(0, ns, attrID)
	scanPrefix := make([]byte, 0, len(attrPrefix)+1+len(prefix))
	scanPrefix = append(scanPrefix, attrPrefix...)
	scanPrefix = append(scanPrefix, tok.IdentExact)
	scanPrefix = append(scanPrefix, prefix...)

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         scanPrefix,
		PrefetchValues: false,
		PrefetchSize:   256,
		KeyOnly:        true,
	})
	defer it.Close()

	var uids []uint64
	for it.Seek(scanPrefix); it.Valid(); it.Next() {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		k := it.Item().Key()
		if len(k) < 20 || !bytes.HasPrefix(k, scanPrefix) {
			break
		}
		uid := binary.BigEndian.Uint64(k[len(k)-8:])
		if afterUID > 0 && uid <= afterUID {
			continue
		}
		uids = append(uids, uid)
	}
	if len(uids) == 0 {
		return nil, nil
	}
	sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
	// Deduplicate
	uniq := uids[:0]
	for _, u := range uids {
		if len(uniq) == 0 || uniq[len(uniq)-1] != u {
			uniq = append(uniq, u)
		}
	}
	if limit > 0 && len(uniq) > limit {
		uniq = uniq[:limit]
	}
	return uniq, nil
}

// ScanTypeFilterRows streams packed Node Rows in 512-row chunks for unindexed predicates
// (including regex without index), supporting:
//   - Immediate early-stop once `limit` matches are collected (when `limit > 0`)
//   - Per-chunk context timeout cancellation
//   - Optional circuit breaker via `maxScanRows` (> 0 enforces limit; 0 = unlimited)
func (s *Store) ScanTypeFilterRows(
	ctx context.Context,
	ns uint32,
	typeNames []string,
	rawAttr string,
	isList bool,
	afterUID uint64,
	limit int,
	maxScanRows int,
	matchFn func(val any) bool,
) ([]uint64, error) {
	if len(typeNames) == 0 || matchFn == nil {
		return nil, nil
	}
	const chunkSize = 512
	attrID := flat.PredicateToAttrID(rawAttr)
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	targetTid := types.StringID
	if su, ok := schema.State().Get(ctx, fullAttr); ok {
		targetTid = types.TypeID(su.ValueType)
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	var matched []uint64
	totalScanned := 0

	for _, typeName := range typeNames {
		typeID := flat.TypeNameToTypeID(typeName)
		prefix := flat.NodeTypePrefix(0, ns, typeID)
		seekKey := prefix
		if afterUID > 0 {
			seekKey = flat.EncodeNodeKey(0, ns, typeID, afterUID+1)
		}

		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: !isList,
			PrefetchSize:   chunkSize,
			KeyOnly:        isList,
		})
		for it.Seek(seekKey); it.Valid(); it.Next() {
			if totalScanned&63 == 0 && ctx.Err() != nil {
				it.Close()
				return nil, ctx.Err()
			}
			k := it.Item().Key()
			if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
				break
			}
			uid := binary.BigEndian.Uint64(k[11:19])
			if afterUID > 0 && uid <= afterUID {
				continue
			}

			totalScanned++
			if maxScanRows > 0 && totalScanned > maxScanRows {
				it.Close()
				return nil, ErrScanBudgetExceeded
			}

			hit := false
			if isList {
				sid := flat.CalculateShardID(uid, 0)
				valTypes, valBytesList, err := s.engine.ScanData(rTxn, sid, ns, attrID, uid)
				if err == nil {
					for i, vb := range valBytesList {
						raw := make([]byte, 1+len(vb))
						raw[0] = valTypes[i]
						copy(raw[1:], vb)
						if dec, ok := decodeStoredVal(raw, targetTid); ok && matchFn(dec) {
							hit = true
							break
						}
					}
				}
			} else {
				rawRow, err := it.Item().ValueCopy(nil)
				if err == nil && len(rawRow) > 0 {
					_, decoded := flat.DecodeNodeRowWithVersion(rawRow)
					if rf, exists := decoded[attrID]; exists {
						raw := make([]byte, 1+len(rf.ValBytes))
						raw[0] = rf.ValType
						copy(raw[1:], rf.ValBytes)
						if dec, ok := decodeStoredVal(raw, targetTid); ok && matchFn(dec) {
							hit = true
						}
					}
				}
			}

			if hit {
				matched = append(matched, uid)
				if limit > 0 && len(typeNames) == 1 && len(matched) >= limit {
					it.Close()
					return matched, nil
				}
			}
		}
		it.Close()
	}

	if len(typeNames) > 1 && len(matched) > 1 {
		sort.Slice(matched, func(i, j int) bool { return matched[i] < matched[j] })
		uniq := matched[:0]
		for _, u := range matched {
			if len(uniq) == 0 || uniq[len(uniq)-1] != u {
				uniq = append(uniq, u)
			}
		}
		matched = uniq
	}
	if limit > 0 && len(matched) > limit {
		matched = matched[:limit]
	}
	return matched, nil
}

// ScanIndexOrderedFilter executes an Order-Driven Index Scan:
// It iterates a sortable single-column index (`exact`/`int`/`float`/`bool`) in ASC or DESC order,
// evaluates `matchFn` on batches of rows (residual filter such as regex), and early-stops
// immediately once `offset + limit` matches are collected.
func (s *Store) ScanIndexOrderedFilter(
	ctx context.Context,
	ns uint32,
	typeName string,
	sortAttr string,
	desc bool,
	filterAttr string,
	isList bool,
	offset int,
	limit int,
	maxScanRows int,
	matchFn func(val any) bool,
) ([]uint64, error) {
	if limit <= 0 || matchFn == nil {
		return nil, nil
	}
	fullSortAttr := x.NamespaceAttr(uint64(ns), sortAttr)
	su, ok := schema.State().Get(ctx, fullSortAttr)
	if !ok {
		return nil, errors.Errorf("native: sort schema not found for %s", sortAttr)
	}
	var sortTokID byte
	for _, tname := range su.Tokenizer {
		if tk, has := tok.GetTokenizer(tname); has && tk.IsSortable() && !tk.IsLossy() {
			sortTokID = tk.Identifier()
			break
		}
	}
	if sortTokID == 0 {
		return nil, errors.Errorf("native: no non-lossy sortable index on %s", sortAttr)
	}

	sortAttrID := flat.PredicateToAttrID(sortAttr)
	attrPrefix := flat.IndexAttrPrefix(0, ns, sortAttrID)
	scanPrefix := append(append([]byte(nil), attrPrefix...), sortTokID)

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	needTotal := offset + limit
	batchSize := needTotal * 2
	if batchSize < 16 {
		batchSize = 16
	}
	if batchSize > 128 {
		batchSize = 128
	}
	if maxScanRows > 0 && batchSize > maxScanRows {
		batchSize = maxScanRows
	}
	nullPrefix := flat.IndexAttrPrefix(0, ns, flat.NullIndexAttrID(sortAttr))

	GlobalMetrics.OrderDrivenScansTotal.Add(1)
	var matched []uint64
	totalScanned := 0
	batchUIDs := make([]uint64, 0, batchSize)

	flushBatch := func() error {
		if len(batchUIDs) == 0 {
			return nil
		}
		if isList {
			listRows, err := s.BatchGetNodeListFields(ctx, ns, batchUIDs, []string{filterAttr})
			if err != nil {
				return err
			}
			for i, uid := range batchUIDs {
				for _, item := range listRows[i][filterAttr] {
					if matchFn(item) {
						matched = append(matched, uid)
						break
					}
				}
				if len(matched) >= needTotal {
					break
				}
			}
		} else {
			rows, err := s.BatchGetNodeRows(ctx, ns, []string{typeName}, batchUIDs, []string{filterAttr})
			if err != nil {
				return err
			}
			for i, uid := range batchUIDs {
				if val, ok := rows[i][filterAttr]; ok && val != nil && matchFn(val) {
					matched = append(matched, uid)
					if len(matched) >= needTotal {
						break
					}
				}
			}
		}
		batchUIDs = batchUIDs[:0]
		return nil
	}

	scanSegment := func(pfx []byte, reverse bool) error {
		if len(matched) >= needTotal {
			return nil
		}
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         pfx,
			PrefetchValues: false,
			PrefetchSize:   batchSize,
			KeyOnly:        true,
			IsReverse:      reverse,
		})
		defer it.Close()

		seekKey := pfx
		if reverse {
			seekKey = prefixUpperBound(pfx)
		}
		for it.Seek(seekKey); it.Valid(); it.Next() {
			if totalScanned&63 == 0 && ctx.Err() != nil {
				return ctx.Err()
			}
			k := it.Item().Key()
			if len(k) < 20 || !bytes.HasPrefix(k, pfx) {
				break
			}
			totalScanned++
			if maxScanRows > 0 && totalScanned > maxScanRows {
				return ErrScanBudgetExceeded
			}
			uid := binary.BigEndian.Uint64(k[len(k)-8:])
			batchUIDs = append(batchUIDs, uid)
			if len(batchUIDs) >= batchSize {
				if err := flushBatch(); err != nil {
					return err
				}
				if len(matched) >= needTotal {
					break
				}
			}
		}
		if len(matched) < needTotal {
			return flushBatch()
		}
		return nil
	}

	// Match SQL / compareAnyVals NULL ordering: ASC -> NULLS FIRST, DESC -> NULLS LAST.
	if !desc {
		if err := scanSegment(nullPrefix, false); err != nil {
			return nil, err
		}
		if err := scanSegment(scanPrefix, false); err != nil {
			return nil, err
		}
	} else {
		if err := scanSegment(scanPrefix, true); err != nil {
			return nil, err
		}
		if err := scanSegment(nullPrefix, false); err != nil {
			return nil, err
		}
	}

	if offset >= len(matched) {
		return nil, nil
	}
	matched = matched[offset:]
	if len(matched) > limit {
		matched = matched[:limit]
	}
	return matched, nil
}

// LookupIndexIsNull returns UIDs where an ordered-indexed scalar attribute is NULL
// in O(log N + K) via the dedicated NullIndexAttrID KeyOnly index.
func (s *Store) LookupIndexIsNull(ctx context.Context, ns uint32, rawAttr string, afterUID uint64, limit int) ([]uint64, error) {
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	pfx := flat.IndexAttrPrefix(0, ns, flat.NullIndexAttrID(rawAttr))
	prefetch := 256
	if limit > 0 && limit < prefetch {
		prefetch = limit
	}
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         pfx,
		PrefetchValues: false,
		PrefetchSize:   prefetch,
		KeyOnly:        true,
	})
	defer it.Close()

	var uids []uint64
	for it.Seek(pfx); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < 20 || !bytes.HasPrefix(k, pfx) {
			break
		}
		uid := binary.BigEndian.Uint64(k[len(k)-8:])
		if afterUID > 0 && uid <= afterUID {
			continue
		}
		uids = append(uids, uid)
		if limit > 0 && len(uids) >= limit {
			break
		}
	}
	return uids, nil
}

// ScanTypeUIDs scans UIDs belonging to `typeName` directly from packed Node Row keys (KeyOnly).
func (s *Store) ScanTypeUIDs(ctx context.Context, ns uint32, typeName string, afterUID uint64, limit int) ([]uint64, error) {
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)
	seekKey := prefix
	if afterUID > 0 {
		seekKey = flat.EncodeNodeKey(0, ns, typeID, afterUID+1)
	}
	prefetch := 256
	if limit > 0 {
		if limit < prefetch {
			prefetch = limit + 1
		} else if limit > prefetch {
			prefetch = limit + 1
			if prefetch > 10240 {
				prefetch = 10240
			}
		}
	} else {
		prefetch = 4096
	}
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
		PrefetchSize:   prefetch,
		KeyOnly:        true,
	})
	defer it.Close()

	var uids []uint64
	if limit > 0 {
		uids = make([]uint64, 0, limit)
	}
	for it.Seek(seekKey); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
			break
		}
		uid := binary.BigEndian.Uint64(k[11:19])
		if afterUID > 0 && uid <= afterUID {
			continue
		}
		uids = append(uids, uid)
		if limit > 0 && len(uids) >= limit {
			break
		}
	}
	return uids, nil
}

// CountTypeUIDs counts all UIDs of `typeName` directly from packed Node Row keys (KeyOnly).
func (s *Store) CountTypeUIDs(ctx context.Context, ns uint32, typeName string) (int, error) {
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
		PrefetchSize:   10000,
		KeyOnly:        true,
	})
	defer it.Close()

	count := 0
	for it.Seek(prefix); it.Valid(); it.Next() {
		if count&1023 == 0 && ctx.Err() != nil {
			return 0, ctx.Err()
		}
		if !bytes.HasPrefix(it.Item().Key(), prefix) {
			break
		}
		count++
	}
	return count, nil
}

// LookupIndexEq finds UIDs matching `rawAttr == value` (supports exact and hash indexes).
func (s *Store) LookupIndexEq(ctx context.Context, ns uint32, rawAttr string, value any, afterUID uint64, limit int) ([]uint64, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	su, ok := schema.State().Get(ctx, fullAttr)
	if !ok {
		return nil, errors.Errorf("native: schema not found for %s", rawAttr)
	}
	schemaType := types.TypeID(su.ValueType)

	var eqTok tok.Tokenizer
	for _, tname := range su.Tokenizer {
		tk, has := tok.GetTokenizer(tname)
		if !has {
			continue
		}
		if tname == "exact" || !tk.IsLossy() {
			eqTok = tk
			break
		}
		if tname == "hash" && eqTok == nil {
			eqTok = tk
		} else if eqTok == nil && tk.Identifier() != tok.IdentTrigram {
			eqTok = tk
		}
	}
	if eqTok == nil {
		return nil, errors.Errorf("native: no equality tokenizer for %s", rawAttr)
	}

	typedVal, err := toTypedVal(value, schemaType)
	if err != nil {
		return nil, err
	}
	tokens, err := tok.BuildTokens(typedVal.Value, eqTok)
	if err != nil || len(tokens) == 0 {
		return nil, err
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	attrID := flat.PredicateToAttrID(rawAttr)
	scanLimit := limit
	if eqTok.IsLossy() {
		scanLimit = 0 // Must filter false positives before applying limit
	}
	uids, err := s.engine.ScanIndexWithContext(ctx, rTxn, 0, ns, attrID, []byte(tokens[0]), afterUID, scanLimit)
	if err != nil || len(uids) == 0 || !eqTok.IsLossy() {
		return uids, err
	}

	// Lossy tokenizer (e.g. hash): verify via BatchGet on packed Node Row.
	vals, present, err := s.batchGetSingleAttrFromRow(ctx, ns, rawAttr, attrID, uids, 0)
	if err != nil {
		return nil, err
	}
	filtered := make([]uint64, 0, len(uids))
	for i, uid := range uids {
		if !present[i] {
			continue
		}
		dst, cerr := types.Convert(vals[i], schemaType)
		if cerr == nil && types.CompareVals("eq", dst, typedVal) {
			filtered = append(filtered, uid)
			if limit > 0 && len(filtered) >= limit {
				break
			}
		}
	}
	return filtered, nil
}

// LookupIndexIn finds UIDs matching `rawAttr IN values` concurrently.
func (s *Store) LookupIndexIn(ctx context.Context, ns uint32, rawAttr string, values []any) ([]uint64, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) == 1 {
		return s.LookupIndexEq(ctx, ns, rawAttr, values[0], 0, 0)
	}
	lists := make([]*pb.List, len(values))
	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	sem := make(chan struct{}, 8)
	for i, v := range values {
		wg.Add(1)
		go func(idx int, val any) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			uids, err := s.LookupIndexEq(ctx, ns, rawAttr, val, 0, 0)
			if err != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = err
				}
				errMu.Unlock()
				return
			}
			lists[idx] = &pb.List{Uids: uids}
		}(i, v)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}
	merged := algo.MergeSorted(lists)
	return merged.Uids, nil
}

// LookupIndexTokens executes fulltext/term token queries (alloftext, anyoftext, allofterms, anyofterms)
// directly against the Flat Storage index using KeyOnly concurrent scans.
func (s *Store) LookupIndexTokens(ctx context.Context, ns uint32, rawAttr string, tokName string, text string, matchAll bool) ([]uint64, error) {
	tk, has := tok.GetTokenizer(tokName)
	if !has {
		return nil, errors.Errorf("native: tokenizer %s not found", tokName)
	}
	tokens, err := tok.BuildTokens(text, tk)
	if err != nil || len(tokens) == 0 {
		return nil, err
	}

	readTs := s.readTimestamp(ctx)
	attrID := flat.PredicateToAttrID(rawAttr)
	lists := make([]*pb.List, len(tokens))

	var wg sync.WaitGroup
	var errMu sync.Mutex
	var firstErr error
	sem := make(chan struct{}, 8)
	for i, token := range tokens {
		wg.Add(1)
		go func(idx int, t string) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			rTxn := s.db.NewTransactionAt(readTs, false)
			defer rTxn.Discard()
			uids, serr := s.engine.ScanIndexWithContext(ctx, rTxn, 0, ns, attrID, []byte(t), 0, 0)
			if serr != nil {
				errMu.Lock()
				if firstErr == nil {
					firstErr = serr
				}
				errMu.Unlock()
				return
			}
			lists[idx] = &pb.List{Uids: uids}
		}(i, token)
	}
	wg.Wait()
	if firstErr != nil {
		return nil, firstErr
	}

	if matchAll {
		res := lists[0]
		for i := 1; i < len(lists); i++ {
			algo.IntersectWith(res, lists[i], res)
			if len(res.Uids) == 0 {
				return nil, nil
			}
		}
		return res.Uids, nil
	}
	return algo.MergeSorted(lists).Uids, nil
}

// LookupIndexRange executes range queries (gt, ge, lt, le, between) on any sortable index
// with **Boundary-Only Verification Pruning**:
// For lossy sortable indexes (like datetime `hour`/`day`/`month`/`year`), interior buckets
// strictly between startToken and endToken are 100% guaranteed to satisfy the predicate and
// SKIP BatchGet verification completely; ONLY boundary-bucket UIDs are verified via BatchGet!
func (s *Store) LookupIndexRange(ctx context.Context, ns uint32, rawAttr string, op string, val1, val2 any) ([]uint64, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	su, ok := schema.State().Get(ctx, fullAttr)
	if !ok {
		return nil, errors.Errorf("native: schema not found for %s", rawAttr)
	}
	schemaType := types.TypeID(su.ValueType)

	var sortTok tok.Tokenizer
	for _, tname := range su.Tokenizer {
		tk, has := tok.GetTokenizer(tname)
		if has && tk.IsSortable() {
			sortTok = tk
			break
		}
	}
	if sortTok == nil {
		return nil, errors.Errorf("native: no sortable index tokenizer for %s", rawAttr)
	}

	tv1, err := toTypedVal(val1, schemaType)
	if err != nil {
		return nil, err
	}
	toks1, err := tok.BuildTokens(tv1.Value, sortTok)
	if err != nil || len(toks1) == 0 {
		return nil, err
	}
	tok1 := []byte(toks1[0])

	var tv2 types.Val
	var tok2 []byte
	isDualBound := op == "between" || op == "range_gt_lt" || op == "range_gt_le" || op == "range_ge_lt"
	if isDualBound {
		tv2, err = toTypedVal(val2, schemaType)
		if err != nil {
			return nil, err
		}
		toks2, err := tok.BuildTokens(tv2.Value, sortTok)
		if err != nil || len(toks2) == 0 {
			return nil, err
		}
		tok2 = []byte(toks2[0])
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	attrID := flat.PredicateToAttrID(rawAttr)
	basePrefix := flat.AttrIndexPrefix(0, ns, attrID)
	tokPrefix := make([]byte, len(basePrefix)+1)
	copy(tokPrefix, basePrefix)
	tokPrefix[len(basePrefix)] = sortTok.Identifier()

	var seekKey []byte
	switch op {
	case "gt", "ge", "between", "range_gt_lt", "range_gt_le", "range_ge_lt":
		seekKey = flat.IndexPrefix(0, ns, attrID, tok1)
	case "lt", "le":
		seekKey = tokPrefix
	default:
		return nil, errors.Errorf("native: unsupported range op %s", op)
	}

	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         tokPrefix,
		PrefetchValues: false,
		PrefetchSize:   5000,
		KeyOnly:        true,
	})
	defer it.Close()

	isLossy := sortTok.IsLossy()
	var guaranteedUIDs []uint64
	var boundaryUIDs []uint64

	steps := 0
	for it.Seek(seekKey); it.Valid(); it.Next() {
		steps++
		if steps&1023 == 0 && ctx.Err() != nil {
			return nil, ctx.Err()
		}
		key := it.Item().Key()
		if !bytes.HasPrefix(key, tokPrefix) || len(key) < len(basePrefix)+9 {
			break
		}
		// EncodeIndexKey layout: AttrIndexPrefix || Token || 0x00 || UID(8B)
		tokenBytes := key[len(basePrefix) : len(key)-9]
		uid := binary.BigEndian.Uint64(key[len(key)-8:])

		switch op {
		case "gt":
			cmp := bytes.Compare(tokenBytes, tok1)
			if cmp < 0 {
				continue
			}
			if cmp == 0 {
				if isLossy {
					boundaryUIDs = append(boundaryUIDs, uid)
				}
				continue
			}
			guaranteedUIDs = append(guaranteedUIDs, uid)

		case "ge":
			cmp := bytes.Compare(tokenBytes, tok1)
			if cmp < 0 {
				continue
			}
			if cmp == 0 && isLossy {
				boundaryUIDs = append(boundaryUIDs, uid)
				continue
			}
			guaranteedUIDs = append(guaranteedUIDs, uid)

		case "lt":
			cmp := bytes.Compare(tokenBytes, tok1)
			if cmp > 0 {
				goto doneScan
			}
			if cmp == 0 {
				if isLossy {
					boundaryUIDs = append(boundaryUIDs, uid)
					continue
				}
				goto doneScan
			}
			guaranteedUIDs = append(guaranteedUIDs, uid)

		case "le":
			cmp := bytes.Compare(tokenBytes, tok1)
			if cmp > 0 {
				goto doneScan
			}
			if cmp == 0 && isLossy {
				boundaryUIDs = append(boundaryUIDs, uid)
				continue
			}
			guaranteedUIDs = append(guaranteedUIDs, uid)

		case "between", "range_gt_lt", "range_gt_le", "range_ge_lt":
			minIncl := op == "between" || op == "range_ge_lt"
			maxIncl := op == "between" || op == "range_gt_le"
			cmpHi := bytes.Compare(tokenBytes, tok2)
			if cmpHi > 0 {
				goto doneScan
			}
			if cmpHi == 0 && !maxIncl {
				if isLossy {
					boundaryUIDs = append(boundaryUIDs, uid)
					continue
				}
				goto doneScan
			}
			cmpLo := bytes.Compare(tokenBytes, tok1)
			if cmpLo < 0 {
				continue
			}
			if cmpLo == 0 && !minIncl {
				if isLossy {
					boundaryUIDs = append(boundaryUIDs, uid)
					continue
				}
				continue
			}
			if isLossy && (cmpLo == 0 || cmpHi == 0) {
				boundaryUIDs = append(boundaryUIDs, uid)
				continue
			}
			guaranteedUIDs = append(guaranteedUIDs, uid)
		}
	}
doneScan:

	// Verify ONLY boundary-bucket UIDs via BatchGet on packed Node Row!
	if len(boundaryUIDs) > 0 {
		vals, present, err := s.batchGetSingleAttrFromRow(ctx, ns, rawAttr, attrID, boundaryUIDs, 0)
		if err != nil {
			return nil, err
		}
		for i, uid := range boundaryUIDs {
			if !present[i] {
				continue
			}
			dst, cerr := types.Convert(vals[i], schemaType)
			if cerr != nil {
				continue
			}
			matched := false
			switch op {
			case "between":
				matched = types.CompareBetween(dst, tv1, tv2)
			case "range_gt_lt":
				matched = types.CompareVals("gt", dst, tv1) && types.CompareVals("lt", dst, tv2)
			case "range_gt_le":
				matched = types.CompareVals("gt", dst, tv1) && types.CompareVals("le", dst, tv2)
			case "range_ge_lt":
				matched = types.CompareVals("ge", dst, tv1) && types.CompareVals("lt", dst, tv2)
			default:
				matched = types.CompareVals(op, dst, tv1)
			}
			if matched {
				guaranteedUIDs = append(guaranteedUIDs, uid)
			}
		}
	}

	sort.Slice(guaranteedUIDs, func(i, j int) bool { return guaranteedUIDs[i] < guaranteedUIDs[j] })
	// Deduplicate in-place.
	if len(guaranteedUIDs) > 1 {
		out := guaranteedUIDs[:1]
		for _, u := range guaranteedUIDs[1:] {
			if u != out[len(out)-1] {
				out = append(out, u)
			}
		}
		guaranteedUIDs = out
	}
	return guaranteedUIDs, nil
}

// ScanExtremum returns the min (isMax=false) or max (isMax=true) value of a sortable indexed predicate in O(1).
func (s *Store) ScanExtremum(ctx context.Context, ns uint32, rawAttr string, isMax bool) (any, bool, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	su, ok := schema.State().Get(ctx, fullAttr)
	if !ok {
		return nil, false, errors.Errorf("native: schema not found for %s", rawAttr)
	}
	schemaType := types.TypeID(su.ValueType)

	var sortTok tok.Tokenizer
	for _, tname := range su.Tokenizer {
		tk, has := tok.GetTokenizer(tname)
		if has && tk.IsSortable() {
			sortTok = tk
			break
		}
	}
	if sortTok == nil {
		return nil, false, errors.Errorf("native: no sortable tokenizer for extremum on %s", rawAttr)
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	attrID := flat.PredicateToAttrID(rawAttr)
	_, uid, found, err := s.engine.ScanIndexExtremum(rTxn, 0, ns, attrID, sortTok.Identifier(), isMax)
	if err != nil || !found {
		return nil, false, err
	}
	// If lossy (e.g. hour), fall back; for exact/int/float/bool/exact string, read the actual value of uid.
	if sortTok.IsLossy() {
		return nil, false, errors.Errorf("native: extremum on lossy tokenizer %s requires full scan", sortTok.Name())
	}
	valType, valBytes, err := s.engine.GetData(rTxn, flat.CalculateShardID(uid, 0), ns, attrID, uid)
	if err != nil || len(valBytes) == 0 {
		return nil, false, err
	}
	dst, err := types.Convert(types.Val{Tid: types.TypeID(valType), Value: valBytes}, schemaType)
	if err != nil {
		return nil, false, err
	}
	return dst.Value, true, nil
}

// BatchGetNodesFields fetches multiple single-value scalar fields for a list of UIDs
// in a SINGLE combined TiKV BatchGet RPC (e.g., 100 rows x 5 fields = 500 keys in 1 RPC)
// and decodes them directly into native Go values (zero JSON round-trip).
func (s *Store) BatchGetNodesFields(ctx context.Context, ns uint32, uids []uint64, rawAttrs []string) ([]map[string]any, error) {
	numNodes := len(uids)
	numAttrs := len(rawAttrs)
	rows := make([]map[string]any, numNodes)
	for i := range rows {
		rows[i] = make(map[string]any, numAttrs+1)
	}
	if numNodes == 0 || numAttrs == 0 {
		return rows, nil
	}

	attrIDs := make([]uint32, numAttrs)
	attrTypes := make([]types.TypeID, numAttrs)
	for j, ra := range rawAttrs {
		attrIDs[j] = flat.PredicateToAttrID(ra)
		fullAttr := x.NamespaceAttr(uint64(ns), ra)
		if su, ok := schema.State().Get(ctx, fullAttr); ok {
			attrTypes[j] = types.TypeID(su.ValueType)
		} else {
			attrTypes[j] = types.StringID
		}
	}

	totalKeys := numNodes * numAttrs
	keys := make([][]byte, totalKeys)
	for i, uid := range uids {
		sid := flat.CalculateShardID(uid, 0)
		base := i * numAttrs
		for j := 0; j < numAttrs; j++ {
			keys[base+j] = flat.EncodeDataKey(sid, ns, attrIDs[j], uid)
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	// Chunk into batches of 2000 keys if very large.
	const batchSize = 2000
	for start := 0; start < totalKeys; start += batchSize {
		end := start + batchSize
		if end > totalKeys {
			end = totalKeys
		}
		resMap, err := rTxn.BatchGet(keys[start:end])
		if err != nil {
			return nil, err
		}
		for kIdx := start; kIdx < end; kIdx++ {
			rawVal, ok := resMap[string(keys[kIdx])]
			if !ok || len(rawVal) <= 1 {
				continue
			}
			nodeIdx := kIdx / numAttrs
			attrIdx := kIdx % numAttrs
			if decoded, ok := decodeStoredVal(rawVal, attrTypes[attrIdx]); ok {
				rows[nodeIdx][rawAttrs[attrIdx]] = decoded
			}
		}
	}
	return rows, nil
}

// batchGetSingleAttrFromRow reads a single packed scalar attribute for `uids`
// directly from packed Node Row KVs (with automatic fallback to legacy DataKey if needed).
func (s *Store) batchGetSingleAttrFromRow(ctx context.Context, ns uint32, rawAttr string, attrID uint32, uids []uint64, readTs uint64, typeNames ...string) ([]types.Val, []bool, error) {
	n := len(uids)
	vals := make([]types.Val, n)
	present := make([]bool, n)
	if n == 0 {
		return vals, present, nil
	}
	if len(typeNames) == 0 {
		if tn := inferTypeNameFromAttr(rawAttr); tn != "" {
			typeNames = []string{tn}
		} else {
			return s.batchGetSingleAttr(ctx, ns, attrID, uids, readTs)
		}
	}
	const batchSize = 2000
	var rTxn x.KVTxn
	var cleanup func()
	if readTs == 0 {
		rTxn, cleanup = s.readKVTxn(ctx)
	} else {
		rTxn = s.db.NewTransactionAt(readTs, false)
		cleanup = func() { rTxn.Discard() }
	}
	defer cleanup()

	numTypes := len(typeNames)
	typeIDs := make([]uint32, numTypes)
	for i, tn := range typeNames {
		typeIDs[i] = flat.TypeNameToTypeID(tn)
	}

	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		chunkLen := end - start
		keys := make([][]byte, chunkLen*numTypes)
		for i, uid := range uids[start:end] {
			sid := flat.CalculateShardID(uid, 0)
			base := i * numTypes
			for j, tid := range typeIDs {
				keys[base+j] = flat.EncodeNodeKey(sid, ns, tid, uid)
			}
		}
		resMap, err := rTxn.BatchGet(keys)
		if err != nil {
			return nil, nil, err
		}
		for i := 0; i < chunkLen; i++ {
			base := i * numTypes
			for j := 0; j < numTypes; j++ {
				rawRow, ok := resMap[string(keys[base+j])]
				if !ok || len(rawRow) < 3 {
					continue
				}
				if vt, vb, found := flat.ExtractRowField(rawRow, attrID); found {
					vals[start+i] = types.Val{
						Tid:   types.TypeID(vt),
						Value: vb,
					}
					present[start+i] = true
					break
				}
			}
		}
	}
	return vals, present, nil
}

func (s *Store) batchGetSingleAttr(ctx context.Context, ns uint32, attrID uint32, uids []uint64, readTs uint64) ([]types.Val, []bool, error) {
	n := len(uids)
	vals := make([]types.Val, n)
	present := make([]bool, n)
	if n == 0 {
		return vals, present, nil
	}
	const batchSize = 2000
	var rTxn x.KVTxn
	var cleanup func()
	if readTs == 0 {
		rTxn, cleanup = s.readKVTxn(ctx)
	} else {
		rTxn = s.db.NewTransactionAt(readTs, false)
		cleanup = func() { rTxn.Discard() }
	}
	defer cleanup()

	for start := 0; start < n; start += batchSize {
		end := start + batchSize
		if end > n {
			end = n
		}
		keys := make([][]byte, end-start)
		for i, uid := range uids[start:end] {
			keys[i] = flat.EncodeDataKey(flat.CalculateShardID(uid, 0), ns, attrID, uid)
		}
		resMap, err := rTxn.BatchGet(keys)
		if err != nil {
			return nil, nil, err
		}
		for i := range uids[start:end] {
			rawVal, ok := resMap[string(keys[i])]
			if !ok || len(rawVal) <= 1 {
				continue
			}
			vals[start+i] = types.Val{
				Tid:   types.TypeID(rawVal[0]),
				Value: rawVal[1:],
			}
			present[start+i] = true
		}
	}
	return vals, present, nil
}
