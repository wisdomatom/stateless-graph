package native

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/pkg/errors"

	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/tok"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

const defaultBackfillBatchSize = 256

// BackfillFieldIndex idempotently builds secondary indexes (and UniqueKeys / HNSW entries)
// for all historical rows of `typeName` for a newly indexed `field`.
// It streams rows in bounded batches so TiKV transactions stay small and fast.
func (s *Store) BackfillFieldIndex(ctx context.Context, ns uint32, typeName string, field CatalogField, batchSize int) (int64, error) {
	return s.backfillFieldIndexWithCheckpoint(ctx, ns, typeName, field, batchSize, 0, false, nil)
}

func (s *Store) backfillFieldIndexWithCheckpoint(
	ctx context.Context,
	ns uint32,
	typeName string,
	field CatalogField,
	batchSize int,
	startAfterUID uint64,
	skipHNSWPurge bool,
	onCheckpoint func(lastUID uint64, batchProcessed int64) error,
) (int64, error) {
	if s == nil {
		return 0, errors.New("native: store is nil")
	}
	if len(field.Tokenizers) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = defaultBackfillBatchSize
	}

	su := catalogFieldToPBSchemaUpdate(ns, field)
	if su == nil {
		return 0, errors.Errorf("native: invalid field definition %s", field.Predicate)
	}
	schemaType := types.TypeID(su.ValueType)
	attrID := flat.PredicateToAttrID(field.Predicate)
	fullAttr := x.NamespaceAttr(uint64(ns), field.Predicate)
	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)

	var tokenizers []tok.Tokenizer
	hasHNSW := false
	for _, tname := range field.Tokenizers {
		if tname == "hnsw" {
			hasHNSW = true
			continue
		}
		if tk, ok := tok.GetTokenizer(tname); ok {
			tokenizers = append(tokenizers, tk)
		}
	}
	if len(tokenizers) == 0 && !hasHNSW {
		return 0, nil
	}

	// For HNSW vector index rebuild/compaction, purge all stale graph keys
	// (__vector, __vector_entry, __vector_dead) first so tombstone bridge edges
	// from deleted nodes are completely reclaimed before rebuilding from live rows.
	if hasHNSW && schemaType == types.VFloatID {
		if !skipHNSWPurge {
			for _, suffix := range []string{"__vector", "__vector_entry", "__vector_dead"} {
				if err := s.purgeAttrDataKeys(ctx, ns, field.Predicate+suffix, 500); err != nil {
					return 0, err
				}
			}
			DefaultVectorCache().InvalidateAll()
		}
		if batchSize > 50 {
			batchSize = 50
		}
	}

	type rowEntry struct {
		uid uint64
		raw []byte
	}

	var totalBackfilled int64
	lastUID := startAfterUID

	for {
		if err := ctx.Err(); err != nil {
			return totalBackfilled, err
		}

		// 1. Read a bounded page of packed Node Rows using a read-only snapshot.
		rTxn, cleanup := s.readKVTxn(ctx)
		seekKey := prefix
		if lastUID > 0 {
			seekKey = flat.EncodeNodeKey(0, ns, typeID, lastUID+1)
		}
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: !field.List && schemaType != types.VFloatID,
			PrefetchSize:   batchSize,
			KeyOnly:        field.List || schemaType == types.VFloatID,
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
			var rawCopy []byte
			if !field.List && schemaType != types.VFloatID {
				val, err := it.Item().ValueCopy(nil)
				if err == nil {
					rawCopy = val
				}
			}
			batch = append(batch, rowEntry{uid: uid, raw: rawCopy})
			lastUID = uid
		}
		it.Close()
		cleanup()

		if len(batch) == 0 {
			break
		}

		// 2. Write missing secondary index keys in a single batched write transaction.
		wTxn := s.Begin(ns, true)
		wroteAny := false
		var batchIndexed int64

		for _, entry := range batch {
			shardID := flat.CalculateShardID(entry.uid, 0)

			if !field.List && schemaType != types.VFloatID {
				if len(entry.raw) == 0 {
					continue
				}
				_, rowMap := flat.DecodeNodeRowWithVersion(entry.raw)
				rf, exists := rowMap[attrID]
				if !exists {
					if hasOrderedTokenizer(tokenizers) {
						if err := s.engine.AddIndex(wTxn.kvTxn, shardID, ns, flat.NullIndexAttrID(field.Predicate), nullIndexToken, entry.uid); err != nil {
							wTxn.Discard()
							return totalBackfilled, err
						}
						wroteAny = true
						batchIndexed++
					}
					continue
				}
				sv, cerr := types.Convert(types.Val{Tid: types.TypeID(rf.ValType), Value: rf.ValBytes}, schemaType)
				if cerr != nil {
					continue
				}
				var geoIdxVal []byte
				if schemaType == types.GeoID {
					geoIdxVal = encodeGeoPointIndexVal(rf.ValBytes)
				}
				uniqTok := pickUniqueTokenizer(tokenizers)
				for _, tk := range tokenizers {
					tokens, terr := tok.BuildTokens(sv.Value, tk)
					if terr != nil {
						wTxn.Discard()
						return totalBackfilled, errors.Wrapf(terr, "backfill: tokenize %s uid=%d", field.Predicate, entry.uid)
					}
					for _, token := range tokens {
						if geoIdxVal != nil {
							if err := s.engine.AddIndexWithValue(wTxn.kvTxn, shardID, ns, attrID, []byte(token), entry.uid, geoIdxVal); err != nil {
								wTxn.Discard()
								return totalBackfilled, err
							}
						} else if err := s.engine.AddIndex(wTxn.kvTxn, shardID, ns, attrID, []byte(token), entry.uid); err != nil {
							wTxn.Discard()
							return totalBackfilled, err
						}
						if field.Unique && uniqTok != nil && tk.Identifier() == uniqTok.Identifier() {
							var uidBuf [8]byte
							binary.BigEndian.PutUint64(uidBuf[:], entry.uid)
							if err := wTxn.kvTxn.Set(flat.EncodeUniqueKey(0, ns, attrID, []byte(token)), uidBuf[:]); err != nil {
								wTxn.Discard()
								return totalBackfilled, err
							}
						}
						wroteAny = true
					}
				}
				batchIndexed++
			} else if field.List {
				valTypes, valBytesList, serr := s.engine.ScanData(wTxn.kvTxn, shardID, ns, attrID, entry.uid)
				if serr != nil || len(valBytesList) == 0 {
					continue
				}
				for i, vb := range valBytesList {
					sv, cerr := types.Convert(types.Val{Tid: types.TypeID(valTypes[i]), Value: vb}, schemaType)
					if cerr != nil {
						continue
					}
					for _, tk := range tokenizers {
						tokens, terr := tok.BuildTokens(sv.Value, tk)
						if terr != nil {
							continue
						}
						for _, token := range tokens {
							if err := s.engine.AddIndex(wTxn.kvTxn, shardID, ns, attrID, []byte(token), entry.uid); err != nil {
								wTxn.Discard()
								return totalBackfilled, err
							}
							wroteAny = true
						}
					}
				}
				batchIndexed++
			} else if hasHNSW && schemaType == types.VFloatID {
				_, valBytes, gerr := s.engine.GetData(wTxn.kvTxn, shardID, ns, attrID, entry.uid)
				if gerr != nil || len(valBytes) == 0 {
					continue
				}
				if err := wTxn.insertVectorHNSW(ctx, fullAttr, entry.uid, valBytes); err != nil {
					wTxn.Discard()
					return totalBackfilled, err
				}
				wroteAny = true
				batchIndexed++
			}
		}

		if wroteAny {
			if err := wTxn.Commit(ctx); err != nil {
				wTxn.Discard()
				return totalBackfilled, errors.Wrapf(err, "backfill: commit batch for %s", field.Predicate)
			}
			totalBackfilled += batchIndexed
			GlobalMetrics.BackfillRowsTotal.Add(batchIndexed)
		} else {
			wTxn.Discard()
		}

		if onCheckpoint != nil {
			if err := onCheckpoint(lastUID, batchIndexed); err != nil {
				return totalBackfilled, err
			}
		}

		if len(batch) < batchSize {
			break
		}
	}

	return totalBackfilled, nil
}

// AddIndexOnlineDDL executes the Google F1 / TiDB 3-stage Online DDL state machine
// for newly indexed predicates on `updatedSchema`:
//  1. Publish as `write_only` (live writes/deletes maintain index; queries skip it).
//  2. Idempotently backfill all historical rows in bounded batches.
//  3. Promote to `public` (emits CatalogDiff so all instances start serving the index).
func (s *Store) AddIndexOnlineDDL(ctx context.Context, ns uint32, updatedSchema CatalogSchema, newIndexedPredicates []string) (int64, error) {
	if len(newIndexedPredicates) == 0 {
		_, err := s.PublishSchemas(ctx, ns, []CatalogSchema{updatedSchema})
		return 0, err
	}
	targetSet := make(map[string]struct{}, len(newIndexedPredicates))
	for _, p := range newIndexedPredicates {
		targetSet[p] = struct{}{}
	}

	// Stage 1: write_only
	stage1 := updatedSchema
	stage1.Fields = make([]CatalogField, len(updatedSchema.Fields))
	copy(stage1.Fields, updatedSchema.Fields)
	var fieldsToBackfill []CatalogField
	for i := range stage1.Fields {
		if _, isNew := targetSet[stage1.Fields[i].Predicate]; isNew {
			stage1.Fields[i].State = FieldStateWriteOnly
			fieldsToBackfill = append(fieldsToBackfill, stage1.Fields[i])
		}
	}
	if _, err := s.PublishSchemas(ctx, ns, []CatalogSchema{stage1}); err != nil {
		return 0, errors.Wrap(err, "online ddl: publish write_only stage")
	}

	// Stage 2: crash-resumable persistent DDLJob backfill (auto-promotes to public on completion).
	// If this process is killed mid-flight, StartBackgroundDDLWorker on restart (or another instance)
	// reclaims the expired lease, resumes from LastUID, and promotes the field to public.
	var totalRows int64
	for _, f := range fieldsToBackfill {
		job := &DDLJob{
			NS:           ns,
			TypeName:     updatedSchema.TypeName,
			Kind:         DDLJobFieldIndex,
			Field:        f,
			BatchSize:    defaultBackfillBatchSize,
			State:        DDLJobPending,
			PromoteField: true,
		}
		if err := s.CreateDDLJob(ctx, job); err != nil {
			return totalRows, errors.Wrapf(err, "online ddl: create ddl job for %s", f.Predicate)
		}
		doneJob, err := s.RunDDLJob(ctx, job.ID, "online-ddl")
		if doneJob != nil {
			totalRows += doneJob.Processed
		}
		if err != nil {
			return totalRows, errors.Wrapf(err, "online ddl: backfill %s", f.Predicate)
		}
	}

	return totalRows, nil
}

// BackfillFacetIndex idempotently builds opt-in secondary facet indexes (`edgeAttr@facetName`)
// for all historical outgoing edges of `typeName` in bounded batches.
func (s *Store) BackfillFacetIndex(
	ctx context.Context,
	ns uint32,
	typeName string,
	edgeAttr string,
	facetNames []string,
	batchSize int,
) (int64, error) {
	return s.backfillFacetIndexWithCheckpoint(ctx, ns, typeName, edgeAttr, facetNames, batchSize, 0, nil)
}

func (s *Store) backfillFacetIndexWithCheckpoint(
	ctx context.Context,
	ns uint32,
	typeName string,
	edgeAttr string,
	facetNames []string,
	batchSize int,
	startAfterUID uint64,
	onCheckpoint func(lastUID uint64, batchProcessed int64) error,
) (int64, error) {
	if s == nil {
		return 0, errors.New("native: store is nil")
	}
	if len(facetNames) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = defaultBackfillBatchSize
	}

	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)

	var totalEdges int64
	lastUID := startAfterUID

	for {
		if err := ctx.Err(); err != nil {
			return totalEdges, err
		}
		rTxn, cleanup := s.readKVTxn(ctx)
		seekKey := prefix
		if lastUID > 0 {
			seekKey = flat.EncodeNodeKey(0, ns, typeID, lastUID+1)
		}
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: false,
			PrefetchSize:   batchSize,
			KeyOnly:        true,
		})
		uids := make([]uint64, 0, batchSize)
		for it.Seek(seekKey); it.Valid() && len(uids) < batchSize; it.Next() {
			k := it.Item().Key()
			if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
				break
			}
			uid := binary.BigEndian.Uint64(k[11:19])
			if lastUID > 0 && uid <= lastUID {
				continue
			}
			uids = append(uids, uid)
			lastUID = uid
		}
		it.Close()
		cleanup()

		if len(uids) == 0 {
			break
		}

		edgeMap, err := s.BatchScanOutEdges(ctx, ns, edgeAttr, uids, true)
		if err != nil {
			return totalEdges, err
		}

		wTxn := s.Begin(ns, true)
		var batchEdges int64
		for _, fromUID := range uids {
			for _, e := range edgeMap[fromUID] {
				if len(e.Facets) == 0 {
					continue
				}
				hasAny := false
				for _, fn := range facetNames {
					if v, ok := e.Facets[fn]; ok && v != nil {
						hasAny = true
						break
					}
				}
				if !hasAny {
					continue
				}
				if err := wTxn.writeFacetIndexEntries(edgeAttr, fromUID, e.ToUID, e.Facets, facetNames); err != nil {
					wTxn.Discard()
					return totalEdges, err
				}
				batchEdges++
			}
		}
		if batchEdges > 0 {
			if err := wTxn.Commit(ctx); err != nil {
				wTxn.Discard()
				return totalEdges, errors.Wrapf(err, "backfill facet index: commit batch for %s", edgeAttr)
			}
			totalEdges += batchEdges
			GlobalMetrics.BackfillRowsTotal.Add(batchEdges)
		} else {
			wTxn.Discard()
		}

		if onCheckpoint != nil {
			if err := onCheckpoint(lastUID, batchEdges); err != nil {
				return totalEdges, err
			}
		}

		if len(uids) < batchSize {
			break
		}
	}
	return totalEdges, nil
}

// BackfillCompositeIndexes idempotently builds composite index keys for all historical NodeRows
// of `typeName` in bounded batches. If `indexName` is non-empty, only that composite index is built.
func (s *Store) BackfillCompositeIndexes(
	ctx context.Context,
	ns uint32,
	typeName string,
	indexName string,
	batchSize int,
) (int64, error) {
	return s.backfillCompositeIndexesWithCheckpoint(ctx, ns, typeName, indexName, batchSize, 0, nil)
}

func (s *Store) backfillCompositeIndexesWithCheckpoint(
	ctx context.Context,
	ns uint32,
	typeName string,
	indexName string,
	batchSize int,
	startAfterUID uint64,
	onCheckpoint func(lastUID uint64, batchProcessed int64) error,
) (int64, error) {
	if s == nil {
		return 0, errors.New("native: store is nil")
	}
	typeID := flat.TypeNameToTypeID(typeName)
	catSchema, ok := DefaultCatalog().GetSchema(ns, typeID)
	if !ok || len(catSchema.CompositeIndexes) == 0 {
		return 0, nil
	}
	if batchSize <= 0 {
		batchSize = defaultBackfillBatchSize
	}

	prefix := flat.NodeTypePrefix(0, ns, typeID)
	type rowEntry struct {
		uid uint64
		raw []byte
	}

	var totalRows int64
	lastUID := startAfterUID

	for {
		if err := ctx.Err(); err != nil {
			return totalRows, err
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
			KeyOnly:        false,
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
		var batchRows int64
		for _, entry := range batch {
			_, rowMap := flat.DecodeNodeRowWithVersion(entry.raw)
			if len(rowMap) == 0 {
				continue
			}
			shardID := flat.CalculateShardID(entry.uid, 0)
			if indexName == "" {
				if err := writeCompositeIndexes(ctx, wTxn, shardID, typeName, typeID, entry.uid, rowMap, false); err != nil {
					wTxn.Discard()
					return totalRows, err
				}
				batchRows++
			} else {
				for _, cidx := range catSchema.CompositeIndexes {
					if cidx.Name != indexName || cidx.State == FieldStateDeleteOnly {
						continue
					}
					tupleBytes, valid, berr := buildCompositeTupleFromRow(ctx, ns, cidx, rowMap)
					if berr != nil {
						wTxn.Discard()
						return totalRows, berr
					}
					if !valid {
						continue
					}
					cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
					if err := s.engine.AddIndex(wTxn.kvTxn, shardID, ns, cAttrID, tupleBytes, entry.uid); err != nil {
						wTxn.Discard()
						return totalRows, err
					}
					if cidx.Unique {
						uKey := flat.EncodeUniqueKey(0, ns, cAttrID, tupleBytes)
						var uidBuf [8]byte
						binary.BigEndian.PutUint64(uidBuf[:], entry.uid)
						if err := wTxn.kvTxn.Set(uKey, uidBuf[:]); err != nil {
							wTxn.Discard()
							return totalRows, err
						}
					}
					batchRows++
				}
			}
		}

		if batchRows > 0 {
			if err := wTxn.Commit(ctx); err != nil {
				wTxn.Discard()
				return totalRows, errors.Wrapf(err, "backfill composite index: commit batch for %s", typeName)
			}
			totalRows += batchRows
			GlobalMetrics.BackfillRowsTotal.Add(batchRows)
		} else {
			wTxn.Discard()
		}

		if onCheckpoint != nil {
			if err := onCheckpoint(lastUID, batchRows); err != nil {
				return totalRows, err
			}
		}

		if len(batch) < batchSize {
			break
		}
	}
	return totalRows, nil
}

// purgeAttrDataKeys deletes all Flat Storage DataKey entries for (ns, rawAttr) in bounded batches.
// Used by HNSW backfill compaction to reclaim tombstone bridge adjacency lists before rebuilding.
func (s *Store) purgeAttrDataKeys(ctx context.Context, ns uint32, rawAttr string, batchSize int) error {
	if batchSize <= 0 {
		batchSize = 500
	}
	attrID := flat.PredicateToAttrID(rawAttr)
	prefix := make([]byte, 11)
	binary.BigEndian.PutUint16(prefix[0:2], 0)
	binary.BigEndian.PutUint32(prefix[2:6], ns)
	prefix[6] = flat.KeyTypeData
	binary.BigEndian.PutUint32(prefix[7:11], attrID)

	var lastKey []byte
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		rTxn, cleanup := s.readKVTxn(ctx)
		seekKey := prefix
		if len(lastKey) > 0 {
			seekKey = append(append([]byte(nil), lastKey...), 0x00)
		}
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:       prefix,
			KeyOnly:      true,
			PrefetchSize: batchSize,
		})
		keys := make([][]byte, 0, batchSize)
		for it.Seek(seekKey); it.Valid() && len(keys) < batchSize; it.Next() {
			k := it.Item().Key()
			if !bytes.HasPrefix(k, prefix) {
				break
			}
			kCopy := append([]byte(nil), k...)
			keys = append(keys, kCopy)
			lastKey = kCopy
		}
		it.Close()
		cleanup()

		if len(keys) == 0 {
			break
		}

		wTxn := s.Begin(ns, true)
		for _, k := range keys {
			if err := wTxn.kvTxn.Delete(k); err != nil {
				wTxn.Discard()
				return err
			}
		}
		if err := wTxn.Commit(ctx); err != nil {
			wTxn.Discard()
			return err
		}
		if len(keys) < batchSize {
			break
		}
	}
	return nil
}
