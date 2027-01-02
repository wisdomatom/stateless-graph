package native

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/pkg/errors"

	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/tok"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

// CompositeIndexHit represents one entry returned by a composite index scan,
// carrying both the matched UID and all decoded index column values (enabling
// zero-fetch Index-Only Covering Scans).
type CompositeIndexHit struct {
	UID    uint64
	Values []any
}

// CompositeRangeBound specifies an optional range filter on the column immediately
// following the equality prefix in a composite index.
type CompositeRangeBound struct {
	Min     any
	Max     any
	MinIncl bool
	MaxIncl bool
}

// buildCompositeTupleFromRow extracts the ordered column values for `cidx` from `rowMap`
// and encodes them into an order-preserving composite tuple.
func buildCompositeTupleFromRow(ctx context.Context, ns uint32, cidx CatalogCompositeIndex, rowMap map[uint32]flat.RowField) ([]byte, bool, error) {
	if len(cidx.Fields) == 0 {
		return nil, false, nil
	}
	vals := make([]any, len(cidx.Fields))
	for i, pred := range cidx.Fields {
		aid := flat.PredicateToAttrID(pred)
		rf, exists := rowMap[aid]
		if !exists {
			if cidx.Unique {
				// Standard SQL semantics: rows with NULL in any unique key column are not constrained.
				return nil, false, nil
			}
			vals[i] = nil
			continue
		}
		fullAttr := x.NamespaceAttr(uint64(ns), pred)
		targetTid := types.TypeID(rf.ValType)
		if su, ok := schema.State().Get(ctx, fullAttr); ok {
			targetTid = types.TypeID(su.ValueType)
		}
		sv, err := types.Convert(types.Val{Tid: types.TypeID(rf.ValType), Value: rf.ValBytes}, targetTid)
		if err != nil {
			return nil, false, err
		}
		vals[i] = sv.Value
	}
	tupleBytes, err := flat.EncodeCompositeTuple(vals)
	if err != nil {
		return nil, false, err
	}
	return tupleBytes, true, nil
}

func writeCompositeIndexes(ctx context.Context, t *Txn, shardID uint16, typeName string, typeID uint32, uid uint64, rowMap map[uint32]flat.RowField, lazyUnique bool) error {
	catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID)
	if !ok || len(catSchema.CompositeIndexes) == 0 {
		return nil
	}
	for _, cidx := range catSchema.CompositeIndexes {
		if cidx.State == FieldStateDeleteOnly {
			continue
		}
		tupleBytes, valid, err := buildCompositeTupleFromRow(ctx, t.ns, cidx, rowMap)
		if err != nil {
			return err
		}
		if !valid {
			continue
		}
		cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
		if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, cAttrID, tupleBytes, uid); err != nil {
			return err
		}
		if cidx.Unique {
			uKey := flat.EncodeUniqueKey(0, t.ns, cAttrID, tupleBytes)
			var uidBuf [8]byte
			binary.BigEndian.PutUint64(uidBuf[:], uid)
			if lazyUnique {
				if lu, ok := t.kvTxn.(x.LazyUniqueKVTxn); ok && lu.SupportsLazyUnique() {
					if err := lu.SetPresumeNotExists(uKey, uidBuf[:]); err != nil {
						return err
					}
					continue
				}
			}
			t.trackLocalUniqueKeys(uKey)
			item, gerr := t.kvTxn.Get(uKey)
			if gerr != nil && !errors.Is(gerr, x.ErrKeyNotFound) {
				return gerr
			}
			if gerr == nil {
				existingBytes, verr := item.ValueCopy(nil)
				if verr != nil {
					return verr
				}
				if len(existingBytes) == 8 {
					existingUID := binary.BigEndian.Uint64(existingBytes)
					if existingUID != uid {
						return errors.Errorf("native: duplicate composite unique key (%s.%s)", typeName, cidx.Name)
					}
				}
			}
			if err := t.kvTxn.Set(uKey, uidBuf[:]); err != nil {
				return err
			}
		}
	}
	return nil
}

func updateCompositeIndexes(ctx context.Context, t *Txn, shardID uint16, typeName string, typeID uint32, uid uint64, oldRowMap, newRowMap map[uint32]flat.RowField) error {
	catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID)
	if !ok || len(catSchema.CompositeIndexes) == 0 {
		return nil
	}
	for _, cidx := range catSchema.CompositeIndexes {
		oldTuple, oldValid, _ := buildCompositeTupleFromRow(ctx, t.ns, cidx, oldRowMap)
		newTuple, newValid, err := buildCompositeTupleFromRow(ctx, t.ns, cidx, newRowMap)
		if err != nil {
			return err
		}
		if oldValid && newValid && bytes.Equal(oldTuple, newTuple) {
			continue
		}
		cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
		if oldValid {
			if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, cAttrID, oldTuple, uid); err != nil {
				return err
			}
			if cidx.Unique {
				oldUKey := flat.EncodeUniqueKey(0, t.ns, cAttrID, oldTuple)
				t.trackLocalUniqueKeys(oldUKey)
				if err := t.kvTxn.Delete(oldUKey); err != nil {
					return err
				}
			}
		}
		if newValid && cidx.State != FieldStateDeleteOnly {
			if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, cAttrID, newTuple, uid); err != nil {
				return err
			}
			if cidx.Unique {
				uKey := flat.EncodeUniqueKey(0, t.ns, cAttrID, newTuple)
				t.trackLocalUniqueKeys(uKey)
				item, gerr := t.kvTxn.Get(uKey)
				if gerr != nil && !errors.Is(gerr, x.ErrKeyNotFound) {
					return gerr
				}
				if gerr == nil {
					existingBytes, verr := item.ValueCopy(nil)
					if verr != nil {
						return verr
					}
					if len(existingBytes) == 8 {
						existingUID := binary.BigEndian.Uint64(existingBytes)
						if existingUID != uid {
							return errors.Errorf("native: duplicate composite unique key (%s.%s)", typeName, cidx.Name)
						}
					}
				}
				var uidBuf [8]byte
				binary.BigEndian.PutUint64(uidBuf[:], uid)
				if err := t.kvTxn.Set(uKey, uidBuf[:]); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func deleteCompositeIndexes(ctx context.Context, t *Txn, shardID uint16, typeName string, typeID uint32, uid uint64, rowMap map[uint32]flat.RowField) error {
	if rowMap == nil {
		return nil
	}
	catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID)
	if !ok || len(catSchema.CompositeIndexes) == 0 {
		return nil
	}
	for _, cidx := range catSchema.CompositeIndexes {
		tupleBytes, valid, err := buildCompositeTupleFromRow(ctx, t.ns, cidx, rowMap)
		if err != nil {
			return err
		}
		if !valid {
			continue
		}
		cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
		if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, cAttrID, tupleBytes, uid); err != nil {
			return err
		}
		if cidx.Unique {
			uKey := flat.EncodeUniqueKey(0, t.ns, cAttrID, tupleBytes)
			t.trackLocalUniqueKeys(uKey)
			if err := t.kvTxn.Delete(uKey); err != nil {
				return err
			}
		}
	}
	return nil
}

// prefixUpperBound returns the smallest byte slice strictly greater than all keys starting with `prefix`.
func prefixUpperBound(prefix []byte) []byte {
	out := make([]byte, len(prefix))
	copy(out, prefix)
	for i := len(out) - 1; i >= 0; i-- {
		if out[i] < 0xFF {
			out[i]++
			return out[:i+1]
		}
	}
	return append(out, 0xFF)
}

// ScanCompositeIndex performs a leftmost-prefix scan on a composite index with optional
// range bounds on the next column, ascending or descending order (using TiKV IterReverse),
// offset/limit pushdown, and returns decoded column values for Index-Only Covering Scans.
func (s *Store) ScanCompositeIndex(
	ctx context.Context,
	ns uint32,
	typeName string,
	cidx CatalogCompositeIndex,
	eqPrefixVals []any,
	rng *CompositeRangeBound,
	desc bool,
	offset int,
	limit int,
) ([]CompositeIndexHit, error) {
	if s == nil {
		return nil, errors.New("native: store is nil")
	}
	GlobalMetrics.CompositeScansTotal.Add(1)

	cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
	attrPrefix := flat.IndexAttrPrefix(0, ns, cAttrID)

	eqBytes, err := flat.EncodeCompositeTuple(eqPrefixVals)
	if err != nil {
		return nil, err
	}
	scanPrefix := make([]byte, 0, len(attrPrefix)+len(eqBytes))
	scanPrefix = append(scanPrefix, attrPrefix...)
	scanPrefix = append(scanPrefix, eqBytes...)

	var minBoundKey, maxBoundKey []byte
	if rng != nil {
		if rng.Min != nil {
			mb, merr := flat.EncodeCompositeTuple([]any{rng.Min})
			if merr != nil {
				return nil, merr
			}
			minBoundKey = append(append([]byte(nil), scanPrefix...), mb...)
		}
		if rng.Max != nil {
			mb, merr := flat.EncodeCompositeTuple([]any{rng.Max})
			if merr != nil {
				return nil, merr
			}
			maxBoundKey = append(append([]byte(nil), scanPrefix...), mb...)
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	prefetch := 256
	if limit > 0 && offset+limit < prefetch {
		prefetch = offset + limit
	}
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         scanPrefix,
		PrefetchValues: false,
		PrefetchSize:   prefetch,
		KeyOnly:        true,
		IsReverse:      desc,
	})
	defer it.Close()

	var seekKey []byte
	if !desc {
		if minBoundKey != nil {
			if rng.MinIncl {
				seekKey = minBoundKey
			} else {
				seekKey = prefixUpperBound(minBoundKey)
			}
		} else {
			seekKey = scanPrefix
		}
	} else {
		if maxBoundKey != nil {
			if rng.MaxIncl {
				seekKey = prefixUpperBound(maxBoundKey)
			} else {
				seekKey = maxBoundKey
			}
		} else {
			seekKey = prefixUpperBound(scanPrefix)
		}
	}

	var hits []CompositeIndexHit
	if limit > 0 {
		hits = make([]CompositeIndexHit, 0, limit)
	}
	skipped := 0

	for it.Seek(seekKey); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) < 20 || !bytes.HasPrefix(k, scanPrefix) {
			break
		}
		// Enforce upper/lower range bounds precisely.
		if rng != nil {
			if !desc && maxBoundKey != nil {
				cmp := bytes.Compare(k[:minInt(len(k), len(maxBoundKey))], maxBoundKey)
				if cmp > 0 || (cmp == 0 && !rng.MaxIncl) {
					break
				}
			}
			if desc && minBoundKey != nil {
				cmp := bytes.Compare(k[:minInt(len(k), len(minBoundKey))], minBoundKey)
				if cmp < 0 || (cmp == 0 && !rng.MinIncl) {
					break
				}
			}
		}

		if skipped < offset {
			skipped++
			continue
		}

		tupleBytes := k[11 : len(k)-9]
		uid := binary.BigEndian.Uint64(k[len(k)-8:])
		vals, derr := flat.DecodeCompositeTuple(tupleBytes)
		if derr != nil {
			continue
		}
		hits = append(hits, CompositeIndexHit{UID: uid, Values: vals})
		if limit > 0 && len(hits) >= limit {
			break
		}
	}
	return hits, nil
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// CountIndexEq counts matching UIDs for a single non-lossy equality index predicate
// using a pure KeyOnly scan (zero UID slice allocation, zero row fetches).
func (s *Store) CountIndexEq(ctx context.Context, ns uint32, rawAttr string, value any) (int, error) {
	fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
	su, ok := schema.State().Get(ctx, fullAttr)
	if !ok {
		return 0, errors.Errorf("native: schema not found for %s", rawAttr)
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
	}
	if eqTok == nil {
		return 0, errors.Errorf("native: no non-lossy equality index on %s", rawAttr)
	}

	typedVal, err := toTypedVal(value, schemaType)
	if err != nil {
		return 0, err
	}
	tokens, err := tok.BuildTokens(typedVal.Value, eqTok)
	if err != nil || len(tokens) == 0 {
		return 0, err
	}

	attrID := flat.PredicateToAttrID(rawAttr)
	prefix := flat.IndexPrefix(0, ns, attrID, []byte(tokens[0]))

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
		PrefetchSize:   256,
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
	GlobalMetrics.CoveringScansTotal.Add(1)
	return count, nil
}

// CountCompositeIndex counts matching entries for a composite index prefix + optional range
// using a pure KeyOnly scan (zero UID allocation, zero row fetches).
func (s *Store) CountCompositeIndex(ctx context.Context, ns uint32, typeName string, cidx CatalogCompositeIndex, eqPrefixVals []any, rng *CompositeRangeBound) (int, error) {
	cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
	attrPrefix := flat.IndexAttrPrefix(0, ns, cAttrID)
	eqBytes, err := flat.EncodeCompositeTuple(eqPrefixVals)
	if err != nil {
		return 0, err
	}
	scanPrefix := append(append([]byte(nil), attrPrefix...), eqBytes...)

	var minBoundKey, maxBoundKey []byte
	if rng != nil {
		if rng.Min != nil {
			mb, merr := flat.EncodeCompositeTuple([]any{rng.Min})
			if merr != nil {
				return 0, merr
			}
			minBoundKey = append(append([]byte(nil), scanPrefix...), mb...)
		}
		if rng.Max != nil {
			mb, merr := flat.EncodeCompositeTuple([]any{rng.Max})
			if merr != nil {
				return 0, merr
			}
			maxBoundKey = append(append([]byte(nil), scanPrefix...), mb...)
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         scanPrefix,
		PrefetchValues: false,
		PrefetchSize:   10000,
		KeyOnly:        true,
	})
	defer it.Close()

	seekKey := scanPrefix
	if minBoundKey != nil {
		if rng.MinIncl {
			seekKey = minBoundKey
		} else {
			seekKey = prefixUpperBound(minBoundKey)
		}
	}

	count := 0
	for it.Seek(seekKey); it.Valid(); it.Next() {
		k := it.Item().Key()
		if !bytes.HasPrefix(k, scanPrefix) {
			break
		}
		if rng != nil && maxBoundKey != nil {
			cmp := bytes.Compare(k[:minInt(len(k), len(maxBoundKey))], maxBoundKey)
			if cmp > 0 || (cmp == 0 && !rng.MaxIncl) {
				break
			}
		}
		count++
	}
	GlobalMetrics.CoveringScansTotal.Add(1)
	return count, nil
}

// BackfillCompositeIndex idempotently builds composite index entries for all historical rows
// of `typeName` in bounded TiKV transactions.
func (s *Store) BackfillCompositeIndex(ctx context.Context, ns uint32, typeName string, cidx CatalogCompositeIndex, batchSize int) (int64, error) {
	if s == nil || len(cidx.Fields) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = defaultBackfillBatchSize
	}

	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)
	cAttrID := flat.CompositeAttrID(typeName, cidx.Name)

	type rowEntry struct {
		uid uint64
		raw []byte
	}
	var totalBackfilled int64
	var lastUID uint64

	for {
		if err := ctx.Err(); err != nil {
			return totalBackfilled, err
		}
		rTxn, cleanup := s.readKVTxn(ctx)
		seekKey := prefix
		if lastUID > 0 {
			seekKey = flat.EncodeNodeKey(0, ns, typeID, lastUID+1)
		}
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: true,
			PrefetchSize:   batchSize,
		})
		batch := make([]rowEntry, 0, batchSize)
		for it.Seek(seekKey); it.Valid() && len(batch) < batchSize; it.Next() {
			k := it.Item().Key()
			if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
				break
			}
			uid := binary.BigEndian.Uint64(k[11:19])
			if lastUID > 0 && uid <= lastUID {
				continue
			}
			val, err := it.Item().ValueCopy(nil)
			if err == nil && len(val) > 0 {
				batch = append(batch, rowEntry{uid: uid, raw: val})
			}
			lastUID = uid
		}
		it.Close()
		cleanup()

		if len(batch) == 0 {
			break
		}

		wTxn := s.Begin(ns, true)
		var batchIndexed int64
		for _, entry := range batch {
			_, rowMap := flat.DecodeNodeRowWithVersion(entry.raw)
			tupleBytes, valid, err := buildCompositeTupleFromRow(ctx, ns, cidx, rowMap)
			if err != nil || !valid {
				continue
			}
			shardID := flat.CalculateShardID(entry.uid, 0)
			if err := s.engine.AddIndex(wTxn.kvTxn, shardID, ns, cAttrID, tupleBytes, entry.uid); err != nil {
				wTxn.Discard()
				return totalBackfilled, err
			}
			if cidx.Unique {
				var uidBuf [8]byte
				binary.BigEndian.PutUint64(uidBuf[:], entry.uid)
				if err := wTxn.kvTxn.Set(flat.EncodeUniqueKey(0, ns, cAttrID, tupleBytes), uidBuf[:]); err != nil {
					wTxn.Discard()
					return totalBackfilled, err
				}
			}
			batchIndexed++
		}
		if batchIndexed > 0 {
			if err := wTxn.Commit(ctx); err != nil {
				wTxn.Discard()
				return totalBackfilled, err
			}
			totalBackfilled += batchIndexed
			GlobalMetrics.BackfillRowsTotal.Add(batchIndexed)
		} else {
			wTxn.Discard()
		}
		if len(batch) < batchSize {
			break
		}
	}
	return totalBackfilled, nil
}

// AddCompositeIndexOnlineDDL runs the 3-stage Online DDL state machine
// (`write_only` -> batched backfill -> `public`) for a composite index.
func (s *Store) AddCompositeIndexOnlineDDL(ctx context.Context, ns uint32, updatedSchema CatalogSchema, cidxName string) (int64, error) {
	// Stage 1: write_only
	stage1 := updatedSchema
	stage1.CompositeIndexes = make([]CatalogCompositeIndex, len(updatedSchema.CompositeIndexes))
	copy(stage1.CompositeIndexes, updatedSchema.CompositeIndexes)
	var targetIdx CatalogCompositeIndex
	found := false
	for i := range stage1.CompositeIndexes {
		if stage1.CompositeIndexes[i].Name == cidxName {
			stage1.CompositeIndexes[i].State = FieldStateWriteOnly
			targetIdx = stage1.CompositeIndexes[i]
			found = true
		}
	}
	if !found {
		return 0, errors.Errorf("online ddl: composite index %s not found on %s", cidxName, updatedSchema.TypeName)
	}
	if _, err := s.PublishSchemas(ctx, ns, []CatalogSchema{stage1}); err != nil {
		return 0, err
	}

	// Stage 2: backfill historical rows
	n, err := s.BackfillCompositeIndex(ctx, ns, updatedSchema.TypeName, targetIdx, defaultBackfillBatchSize)
	if err != nil {
		return n, err
	}

	// Stage 3: promote to public
	stage3 := updatedSchema
	stage3.CompositeIndexes = make([]CatalogCompositeIndex, len(updatedSchema.CompositeIndexes))
	copy(stage3.CompositeIndexes, updatedSchema.CompositeIndexes)
	for i := range stage3.CompositeIndexes {
		if stage3.CompositeIndexes[i].Name == cidxName {
			stage3.CompositeIndexes[i].State = FieldStatePublic
		}
	}
	if _, err := s.PublishSchemas(ctx, ns, []CatalogSchema{stage3}); err != nil {
		return n, err
	}
	return n, nil
}
