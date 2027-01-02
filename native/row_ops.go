package native

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"sort"
	"strings"

	"github.com/dgryski/go-farm"
	"github.com/pkg/errors"

	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/tok"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

// isPackedRowAttr returns true if a predicate's value is stored inside the Node Row KV
// rather than an external DataKey / ListDataKey.
func isPackedRowAttr(meta *cachedSchemaMeta) bool {
	return !meta.isList && meta.schemaType != types.VFloatID
}

// SetNodeRow writes all scalar fields of a new node by packing all regular scalars into
// ONE single Node Row KV (KeyTypeNode = 0x06: TypeID || UID), completely eliminating
// per-field DataKeys.
func (t *Txn) SetNodeRow(ctx context.Context, bctx *BatchWriteContext, typeName string, uid uint64, fields []ScalarField) error {
	_ = DefaultCatalog().EnsureLease(ctx, t.store, t.ns)
	shardID := flat.CalculateShardID(uid, 0)
	typeID := flat.TypeNameToTypeID(typeName)
	rowFields := make([]flat.RowField, 0, len(fields))

	for _, f := range fields {
		if f.Value == nil {
			continue
		}
		meta, err := bctx.getMeta(ctx, f.Attr)
		if err != nil {
			return err
		}
		typedVal, err := toTypedVal(f.Value, meta.schemaType)
		if err != nil {
			return errors.Wrapf(err, "native: convert value for %s", f.Attr)
		}
		binVal := types.Val{Tid: types.BinaryID}
		if err := types.Marshal(typedVal, &binVal); err != nil {
			return errors.Wrapf(err, "native: marshal value for %s", f.Attr)
		}
		valBytes := binVal.Value.([]byte)

		if isPackedRowAttr(meta) {
			rowFields = append(rowFields, flat.RowField{
				AttrID:   meta.attrID,
				ValType:  byte(meta.schemaType),
				ValBytes: valBytes,
			})
		} else if meta.isList {
			itemHash := farm.Fingerprint64(valBytes)
			if err := t.store.engine.AddListData(t.kvTxn, shardID, t.ns, meta.attrID, uid, itemHash, byte(meta.schemaType), valBytes); err != nil {
				return err
			}
		} else {
			// VFloatID (vector) stored in separate DataKey to keep Node Row compact.
			if err := t.store.engine.SetData(t.kvTxn, shardID, t.ns, meta.attrID, uid, byte(meta.schemaType), valBytes); err != nil {
				return err
			}
		}

		if meta.isIndexed && len(meta.tokenizers) > 0 {
			var geoIdxVal []byte
			if meta.schemaType == types.GeoID {
				geoIdxVal = encodeGeoPointIndexVal(valBytes)
			}
			for _, tk := range meta.tokenizers {
				tokens, err := tok.BuildTokens(typedVal.Value, tk)
				if err != nil {
					return errors.Wrapf(err, "native: tokenize %s", f.Attr)
				}
				for _, token := range tokens {
					if geoIdxVal != nil {
						if err := t.store.engine.AddIndexWithValue(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid, geoIdxVal); err != nil {
							return err
						}
					} else if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid); err != nil {
						return err
					}
				}
			}
		}
		if meta.isIndexed && meta.schemaType == types.VFloatID {
			if err := t.insertVectorHNSW(ctx, meta.fullAttr, uid, valBytes); err != nil {
				return err
			}
		}
	}

	// Maintain NULL index entries for omitted ordered-index scalar fields & composite indexes.
	if catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID); ok {
		rm := make(map[uint32]flat.RowField, len(rowFields))
		for _, rf := range rowFields {
			rm[rf.AttrID] = rf
		}
		for _, cf := range catSchema.Fields {
			if cf.State == FieldStateDeleteOnly || cf.List || cf.Predicate == "" || !hasOrderedTokenizerNames(cf.Tokenizers) {
				continue
			}
			if cf.ValueType == "uid" || cf.ValueType == "geo" || cf.ValueType == "float32vector" {
				continue
			}
			if _, present := rm[flat.PredicateToAttrID(cf.Predicate)]; !present {
				if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, flat.NullIndexAttrID(cf.Predicate), nullIndexToken, uid); err != nil {
					return err
				}
			}
		}
		if len(catSchema.CompositeIndexes) > 0 {
			if err := writeCompositeIndexes(ctx, t, shardID, typeName, typeID, uid, rm, true); err != nil {
				return err
			}
		}
	}

	// Single TiKV KV write for the entire node's scalar fields + type membership + SchemaVer!
	nodeKey := flat.EncodeNodeKey(shardID, t.ns, typeID, uid)
	GlobalMetrics.NodeRowsWritten.Add(1)
	DefaultStats().RecordTableMutation(t.ns, typeName, 1)
	return t.kvTxn.Set(nodeKey, flat.EncodeNodeRowWithVersion(DefaultCatalog().LocalVersion(t.ns), rowFields))
}

// UpdateNodeRow updates scalar fields of an existing node using 1 Get(NodeKey) + 1 Set(NodeKey),
// cleanly removing old secondary indexes and UniqueKeys before writing new ones.
func (t *Txn) UpdateNodeRow(ctx context.Context, bctx *BatchWriteContext, typeName string, uid uint64, fields []ScalarField, uniqueAttrs map[string]bool) error {
	if len(fields) == 0 {
		return nil
	}
	_ = DefaultCatalog().EnsureLease(ctx, t.store, t.ns)
	shardID := flat.CalculateShardID(uid, 0)
	typeID := flat.TypeNameToTypeID(typeName)
	nodeKey := flat.EncodeNodeKey(shardID, t.ns, typeID, uid)

	// Track nodeKey for commit-time OCC conflict detection on local BadgerDB.
	t.trackLocalNodeKey(nodeKey)

	// 1 single Get to load all existing packed scalar fields + row SchemaVer barrier!
	rowMap := make(map[uint32]flat.RowField)
	item, gerr := t.kvTxn.Get(nodeKey)
	if gerr != nil && !errors.Is(gerr, x.ErrKeyNotFound) {
		return gerr
	}
	if gerr == nil {
		raw, verr := item.ValueCopy(nil)
		if verr != nil {
			return verr
		}
		if len(raw) > 0 {
			rowVer, decoded := flat.DecodeNodeRowWithVersion(raw)
			if rowVer > DefaultCatalog().LocalVersion(t.ns) {
				GlobalMetrics.RowBarrierSyncs.Add(1)
				if serr := DefaultCatalog().EnsureVersion(ctx, t.store, t.ns, rowVer); serr == nil {
					bctx.Reset()
				}
			}
			if decoded != nil {
				rowMap = decoded
			}
		}
	}

	// Snapshot old rowMap before mutation if composite indexes exist on this type.
	var oldRowSnapshot map[uint32]flat.RowField
	if catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID); ok && len(catSchema.CompositeIndexes) > 0 {
		oldRowSnapshot = make(map[uint32]flat.RowField, len(rowMap))
		for k, v := range rowMap {
			oldRowSnapshot[k] = v
		}
	}

	rowModified := false
	for _, f := range fields {
		meta, err := bctx.getMeta(ctx, f.Attr)
		if err != nil {
			return err
		}

		// Clean old indexes & UniqueKey for single-value packed fields.
		if isPackedRowAttr(meta) {
			rowModified = true
			oldRF, exists := rowMap[meta.attrID]
			uniqTok := pickUniqueTokenizer(meta.tokenizers)
			if exists && meta.isIndexed && len(meta.tokenizers) > 0 {
				if oldSv, cerr := types.Convert(types.Val{Tid: types.TypeID(oldRF.ValType), Value: oldRF.ValBytes}, meta.schemaType); cerr == nil {
					for _, tk := range meta.tokenizers {
						if oldTokens, terr := tok.BuildTokens(oldSv.Value, tk); terr == nil {
							for _, token := range oldTokens {
								if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid); err != nil {
									return err
								}
								if uniqueAttrs[f.Attr] && uniqTok != nil && tk.Identifier() == uniqTok.Identifier() {
									oldUKey := flat.EncodeUniqueKey(0, t.ns, meta.attrID, []byte(token))
									t.trackLocalUniqueKeys(oldUKey)
									if err := t.kvTxn.Delete(oldUKey); err != nil {
										return err
									}
								}
							}
						}
					}
				}
			}

			if f.Value == nil {
				delete(rowMap, meta.attrID)
				if meta.isIndexed && hasOrderedTokenizer(meta.tokenizers) {
					if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, flat.NullIndexAttrID(f.Attr), nullIndexToken, uid); err != nil {
						return err
					}
				}
				continue
			}
			if !exists && meta.isIndexed && hasOrderedTokenizer(meta.tokenizers) {
				_ = t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, flat.NullIndexAttrID(f.Attr), nullIndexToken, uid)
			}

			typedVal, err := toTypedVal(f.Value, meta.schemaType)
			if err != nil {
				return errors.Wrapf(err, "native: convert update value for %s", f.Attr)
			}
			binVal := types.Val{Tid: types.BinaryID}
			if err := types.Marshal(typedVal, &binVal); err != nil {
				return errors.Wrapf(err, "native: marshal update value for %s", f.Attr)
			}
			valBytes := binVal.Value.([]byte)

			rowMap[meta.attrID] = flat.RowField{
				AttrID:   meta.attrID,
				ValType:  byte(meta.schemaType),
				ValBytes: valBytes,
			}

			if meta.isIndexed && len(meta.tokenizers) > 0 {
				var geoIdxVal []byte
				if meta.schemaType == types.GeoID {
					geoIdxVal = encodeGeoPointIndexVal(valBytes)
				}
				for _, tk := range meta.tokenizers {
					tokens, terr := tok.BuildTokens(typedVal.Value, tk)
					if terr != nil {
						return terr
					}
					for _, token := range tokens {
						if geoIdxVal != nil {
							if err := t.store.engine.AddIndexWithValue(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid, geoIdxVal); err != nil {
								return err
							}
						} else if err := t.store.engine.AddIndex(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid); err != nil {
							return err
						}
						if uniqueAttrs[f.Attr] && uniqTok != nil && tk.Identifier() == uniqTok.Identifier() {
							uKey := flat.EncodeUniqueKey(0, t.ns, meta.attrID, []byte(token))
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
									if existingUID := binary.BigEndian.Uint64(existingBytes); existingUID != 0 && existingUID != uid {
										return errors.Errorf("native: duplicate unique key (%s=%v)", f.Attr, f.Value)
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
			}
			continue
		}

		// Non-packed fields (e.g. VFloatID vectors) use DataKey + HNSW.
		if f.Value == nil {
			_ = t.store.engine.DeleteData(t.kvTxn, shardID, t.ns, meta.attrID, uid)
			continue
		}
		typedVal, err := toTypedVal(f.Value, meta.schemaType)
		if err != nil {
			return errors.Wrapf(err, "native: convert update value for %s", f.Attr)
		}
		binVal := types.Val{Tid: types.BinaryID}
		if err := types.Marshal(typedVal, &binVal); err != nil {
			return errors.Wrapf(err, "native: marshal update value for %s", f.Attr)
		}
		valBytes := binVal.Value.([]byte)
		if err := t.store.engine.SetData(t.kvTxn, shardID, t.ns, meta.attrID, uid, byte(meta.schemaType), valBytes); err != nil {
			return err
		}
		if meta.isIndexed && meta.schemaType == types.VFloatID {
			if err := t.insertVectorHNSW(ctx, meta.fullAttr, uid, valBytes); err != nil {
				return err
			}
		}
	}

	if rowModified {
		if oldRowSnapshot != nil {
			if err := updateCompositeIndexes(ctx, t, shardID, typeName, typeID, uid, oldRowSnapshot, rowMap); err != nil {
				return err
			}
		}
		outFields := make([]flat.RowField, 0, len(rowMap))
		for _, rf := range rowMap {
			outFields = append(outFields, rf)
		}
		if err := t.kvTxn.Set(nodeKey, flat.EncodeNodeRowWithVersion(DefaultCatalog().LocalVersion(t.ns), outFields)); err != nil {
			return err
		}
	}
	return nil
}

// DeleteNodeRow deletes a node's packed row KV, all its secondary indexes, UniqueKeys,
// external list/vector data, and outgoing/reverse edges.
// If the row was written by a newer SchemaVersion than this instance knows about,
// it synchronously pulls the missing CatalogDiffs before cleaning indexes so zero orphan indexes remain.
func (t *Txn) DeleteNodeRow(ctx context.Context, bctx *BatchWriteContext, typeName string, uid uint64, scalarAttrs []string, edgeAttrs []string) error {
	shardID := flat.CalculateShardID(uid, 0)
	typeID := flat.TypeNameToTypeID(typeName)
	nodeKey := flat.EncodeNodeKey(shardID, t.ns, typeID, uid)

	// Track nodeKey for commit-time OCC conflict detection on local BadgerDB.
	t.trackLocalNodeKey(nodeKey)

	// 1 single Get to fetch all packed fields + row SchemaVer barrier!
	var rowMap map[uint32]flat.RowField
	var syncedNewer bool
	delItem, delErr := t.kvTxn.Get(nodeKey)
	if delErr != nil && !errors.Is(delErr, x.ErrKeyNotFound) {
		return delErr
	}
	if delErr == nil {
		raw, verr := delItem.ValueCopy(nil)
		if verr != nil {
			return verr
		}
		if len(raw) > 0 {
			var rowVer uint64
			rowVer, rowMap = flat.DecodeNodeRowWithVersion(raw)
			if rowVer > DefaultCatalog().LocalVersion(t.ns) {
				GlobalMetrics.RowBarrierSyncs.Add(1)
				if serr := DefaultCatalog().EnsureVersion(ctx, t.store, t.ns, rowVer); serr == nil {
					bctx.Reset()
					syncedNewer = true
				}
			}
		}
	}

	// Merge any newly synced CatalogSchema fields unknown to a stale caller.
	allScalarAttrs := scalarAttrs
	allEdgeAttrs := edgeAttrs
	if syncedNewer {
		if catSchema, ok := DefaultCatalog().GetSchema(t.ns, typeID); ok {
			scalarSet := make(map[string]struct{}, len(scalarAttrs))
			for _, a := range scalarAttrs {
				scalarSet[a] = struct{}{}
			}
			edgeSet := make(map[string]struct{}, len(edgeAttrs))
			for _, a := range edgeAttrs {
				edgeSet[a] = struct{}{}
			}
			for _, f := range catSchema.Fields {
				if f.ValueType == "uid" {
					if _, exists := edgeSet[f.Predicate]; !exists {
						allEdgeAttrs = append(allEdgeAttrs, f.Predicate)
						edgeSet[f.Predicate] = struct{}{}
					}
				} else {
					if _, exists := scalarSet[f.Predicate]; !exists {
						allScalarAttrs = append(allScalarAttrs, f.Predicate)
						scalarSet[f.Predicate] = struct{}{}
					}
				}
			}
		}
	}

	for _, attr := range allScalarAttrs {
		meta, err := bctx.getMeta(ctx, attr)
		if err != nil {
			continue
		}
		if isPackedRowAttr(meta) {
			if meta.isIndexed && len(meta.tokenizers) > 0 {
				uniqTok := pickUniqueTokenizer(meta.tokenizers)
				if rf, exists := rowMap[meta.attrID]; exists {
					if sv, cerr := types.Convert(types.Val{Tid: types.TypeID(rf.ValType), Value: rf.ValBytes}, meta.schemaType); cerr == nil {
						for _, tk := range meta.tokenizers {
							if tokens, terr := tok.BuildTokens(sv.Value, tk); terr == nil {
								for _, token := range tokens {
									if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid); err != nil {
										return err
									}
									if uniqTok != nil && tk.Identifier() == uniqTok.Identifier() {
										oldUKey := flat.EncodeUniqueKey(0, t.ns, meta.attrID, []byte(token))
										t.trackLocalUniqueKeys(oldUKey)
										if err := t.kvTxn.Delete(oldUKey); err != nil {
											return err
										}
									}
								}
							}
						}
					}
				} else if hasOrderedTokenizer(meta.tokenizers) {
					if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, flat.NullIndexAttrID(attr), nullIndexToken, uid); err != nil {
						return err
					}
				}
			}
		} else if meta.isList {
			if meta.isIndexed && len(meta.tokenizers) > 0 {
				valTypes, valBytesList, serr := t.store.engine.ScanData(t.kvTxn, shardID, t.ns, meta.attrID, uid)
				if serr != nil {
					return serr
				}
				for i, vb := range valBytesList {
					sv, cerr := types.Convert(types.Val{Tid: types.TypeID(valTypes[i]), Value: vb}, meta.schemaType)
					if cerr != nil {
						return cerr
					}
					for _, tk := range meta.tokenizers {
						tokens, terr := tok.BuildTokens(sv.Value, tk)
						if terr != nil {
							return terr
						}
						for _, token := range tokens {
							if err := t.store.engine.DeleteIndex(t.kvTxn, shardID, t.ns, meta.attrID, []byte(token), uid); err != nil {
								return err
							}
						}
					}
				}
			}
			if err := t.store.engine.DeleteAllData(t.kvTxn, shardID, t.ns, meta.attrID, uid); err != nil {
				return err
			}
		} else {
			if err := t.store.engine.DeleteData(t.kvTxn, shardID, t.ns, meta.attrID, uid); err != nil {
				return err
			}
			if meta.schemaType == types.VFloatID {
				// Keep the node's __vector adjacency list as a tombstone navigation bridge
				// (reclaimed on BackfillFieldIndex), and invalidate the vector cache on Commit
				// so deleted nodes are immediately invisible to HNSW search.
				t.vectorDirty = true
			}
		}
	}

	// Delete composite indexes (using freshly synced Active Catalog if Row SchemaVer barrier fired).
	if err := deleteCompositeIndexes(ctx, t, shardID, typeName, typeID, uid, rowMap); err != nil {
		return err
	}

	// Delete the packed Node Row KV itself.
	GlobalMetrics.NodeRowsDeleted.Add(1)
	DefaultStats().RecordTableMutation(t.ns, typeName, 1)
	if err := t.kvTxn.Delete(nodeKey); err != nil {
		return err
	}

	// Delete outgoing & reverse edges.
	for _, attr := range allEdgeAttrs {
		meta, err := bctx.getMeta(ctx, attr)
		if err != nil {
			continue
		}
		it, serr := t.store.engine.ScanOutEdgesKeyOnly(t.kvTxn, shardID, t.ns, meta.attrID, uid, 0)
		if serr != nil {
			return serr
		}
		var toUIDs []uint64
		for it.Next() {
			toUIDs = append(toUIDs, it.Entry().ToUID)
		}
		it.Close()
		for _, toUID := range toUIDs {
			if err := t.store.engine.DeleteEdge(t.kvTxn, shardID, t.ns, meta.attrID, uid, toUID); err != nil {
				return err
			}
			if meta.isReversed {
				if err := t.store.engine.DeleteReverseEdge(t.kvTxn, flat.CalculateShardID(toUID, 0), t.ns, meta.attrID, toUID, uid); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

// BatchGetNodeRows fetches multiple scalar fields for a list of UIDs using ONE BatchGet
// of packed Node Row Keys (1 key per node instead of 1 key per field!).
// `typeNames` contains the concrete type name(s) (1 for concrete types, N for interfaces).
func (s *Store) BatchGetNodeRows(ctx context.Context, ns uint32, typeNames []string, uids []uint64, rawAttrs []string) ([]map[string]any, error) {
	numNodes := len(uids)
	rows := make([]map[string]any, numNodes)
	for i := range rows {
		rows[i] = make(map[string]any, len(rawAttrs)+1)
	}
	if numNodes == 0 || len(typeNames) == 0 {
		return rows, nil
	}

	// Separate packed scalar attrs from external VFloatID attrs.
	type attrMeta struct {
		rawAttr string
		attrID  uint32
		tid     types.TypeID
	}
	packedAttrs := make([]attrMeta, 0, len(rawAttrs))
	extAttrs := make([]attrMeta, 0)
	for _, ra := range rawAttrs {
		aid := flat.PredicateToAttrID(ra)
		fullAttr := x.NamespaceAttr(uint64(ns), ra)
		tid := types.StringID
		if su, ok := schema.State().Get(ctx, fullAttr); ok {
			tid = types.TypeID(su.ValueType)
		}
		if tid == types.VFloatID {
			extAttrs = append(extAttrs, attrMeta{rawAttr: ra, attrID: aid, tid: tid})
		} else {
			packedAttrs = append(packedAttrs, attrMeta{rawAttr: ra, attrID: aid, tid: tid})
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	// 1) BatchGet packed Node Row Keys (ONLY len(uids)*len(typeNames) keys!).
	if len(packedAttrs) > 0 || len(typeNames) > 1 {
		numTypes := len(typeNames)
		typeIDs := make([]uint32, numTypes)
		for tIdx, tn := range typeNames {
			typeIDs[tIdx] = flat.TypeNameToTypeID(tn)
		}
		totalKeys := numNodes * numTypes
		keys := make([][]byte, totalKeys)
		for i, uid := range uids {
			sid := flat.CalculateShardID(uid, 0)
			base := i * numTypes
			for tIdx, tid := range typeIDs {
				keys[base+tIdx] = flat.EncodeNodeKey(sid, ns, tid, uid)
			}
		}

		shared := TxnFromContext(ctx)
		const batchSize = 2000
		for start := 0; start < totalKeys; start += batchSize {
			end := start + batchSize
			if end > totalKeys {
				end = totalKeys
			}
			var resMap map[string][]byte
			if shared != nil && !shared.isWrite {
				var missingKeys [][]byte
				resMap = make(map[string][]byte, end-start)
				stats := ExecStatsFromContext(ctx)
				for kIdx := start; kIdx < end; kIdx++ {
					ks := string(keys[kIdx])
					if raw, ok := shared.getCachedRow(ks); ok {
						resMap[ks] = raw
						if stats != nil {
							stats.RowCacheHits.Add(1)
						}
					} else {
						missingKeys = append(missingKeys, keys[kIdx])
					}
				}
				if len(missingKeys) > 0 {
					fetched, err := rTxn.BatchGet(missingKeys)
					if err != nil {
						return nil, err
					}
					shared.putCachedRows(fetched)
					for k, v := range fetched {
						resMap[k] = v
					}
				}
			} else {
				var err error
				resMap, err = rTxn.BatchGet(keys[start:end])
				if err != nil {
					return nil, err
				}
			}
			for kIdx := start; kIdx < end; kIdx++ {
				rawRow, ok := resMap[string(keys[kIdx])]
				if !ok || len(rawRow) < 3 {
					continue
				}
				nodeIdx := kIdx / numTypes
				typeIdx := kIdx % numTypes
				if numTypes > 1 {
					rows[nodeIdx]["__typename"] = typeNames[typeIdx]
				}
				decoded := flat.DecodeNodeRow(rawRow)
				if decoded == nil {
					continue
				}
				for _, am := range packedAttrs {
					if rf, has := decoded[am.attrID]; has {
						rawVal := make([]byte, 1+len(rf.ValBytes))
						rawVal[0] = rf.ValType
						copy(rawVal[1:], rf.ValBytes)
						if val, okDec := decodeStoredVal(rawVal, am.tid); okDec {
							rows[nodeIdx][am.rawAttr] = val
						}
					}
				}
			}
		}
	}

	// 2) External VFloatID attrs (if any requested).
	if len(extAttrs) > 0 {
		numExt := len(extAttrs)
		keys := make([][]byte, numNodes*numExt)
		for i, uid := range uids {
			sid := flat.CalculateShardID(uid, 0)
			base := i * numExt
			for j, am := range extAttrs {
				keys[base+j] = flat.EncodeDataKey(sid, ns, am.attrID, uid)
			}
		}
		resMap, err := rTxn.BatchGet(keys)
		if err != nil {
			return nil, err
		}
		for kIdx, k := range keys {
			rawVal, ok := resMap[string(k)]
			if !ok || len(rawVal) <= 1 {
				continue
			}
			nodeIdx := kIdx / numExt
			attrIdx := kIdx % numExt
			if val, okDec := decodeStoredVal(rawVal, extAttrs[attrIdx].tid); okDec {
				rows[nodeIdx][extAttrs[attrIdx].rawAttr] = val
			}
		}
	}

	return rows, nil
}

// GetNodeTypesForCandidates resolves the concrete type name of each UID by batch-checking
// packed Node Row Keys across candidateTypes in a single BatchGet RPC.
func (s *Store) GetNodeTypesForCandidates(ctx context.Context, ns uint32, uids []uint64, candidateTypes []string) (map[uint64]string, error) {
	out := make(map[uint64]string, len(uids))
	if len(uids) == 0 || len(candidateTypes) == 0 {
		return out, nil
	}
	numTypes := len(candidateTypes)
	typeIDs := make([]uint32, numTypes)
	for i, tn := range candidateTypes {
		typeIDs[i] = flat.TypeNameToTypeID(tn)
	}
	keys := make([][]byte, len(uids)*numTypes)
	for i, uid := range uids {
		sid := flat.CalculateShardID(uid, 0)
		base := i * numTypes
		for j, tid := range typeIDs {
			keys[base+j] = flat.EncodeNodeKey(sid, ns, tid, uid)
		}
	}
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	resMap, err := rTxn.BatchGet(keys)
	if err != nil {
		return nil, err
	}
	if shared := TxnFromContext(ctx); shared != nil && !shared.isWrite {
		shared.putCachedRows(resMap)
	}
	for kIdx, k := range keys {
		if _, found := resMap[string(k)]; found {
			uid := uids[kIdx/numTypes]
			if _, already := out[uid]; !already {
				out[uid] = candidateTypes[kIdx%numTypes]
			}
		}
	}
	return out, nil
}

// ScanTypeUIDRange performs an O(log N + K) KeyOnly range scan over packed Node Row keys
// ([TypeID || UID(8B BE)]) for the given typeNames, bounded by optional minUID/maxUID,
// afterUID cursor, and limit.
func (s *Store) ScanTypeUIDRange(
	ctx context.Context,
	ns uint32,
	typeNames []string,
	minUID uint64, minIncl bool,
	maxUID uint64, maxIncl bool,
	afterUID uint64,
	limit int,
) ([]uint64, error) {
	if len(typeNames) == 0 {
		return nil, nil
	}
	var lo uint64
	if minUID > 0 {
		if !minIncl {
			if minUID == math.MaxUint64 {
				return nil, nil
			}
			lo = minUID + 1
		} else {
			lo = minUID
		}
	}
	if afterUID > 0 {
		if afterUID == math.MaxUint64 {
			return nil, nil
		}
		if afterUID+1 > lo {
			lo = afterUID + 1
		}
	}
	hasMax := maxUID > 0
	var hi uint64
	if hasMax {
		if !maxIncl {
			hi = maxUID - 1
		} else {
			hi = maxUID
		}
		if lo > hi {
			return nil, nil
		}
	}

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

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

	var uids []uint64
	if limit > 0 {
		uids = make([]uint64, 0, limit)
	}

	singleType := len(typeNames) == 1
	for _, typeName := range typeNames {
		typeID := flat.TypeNameToTypeID(typeName)
		prefix := flat.NodeTypePrefix(0, ns, typeID)
		seekKey := prefix
		if lo > 0 {
			seekKey = flat.EncodeNodeKey(0, ns, typeID, lo)
		}

		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: false,
			PrefetchSize:   prefetch,
			KeyOnly:        true,
		})
		for it.Seek(seekKey); it.Valid(); it.Next() {
			if ctx.Err() != nil {
				it.Close()
				return nil, ctx.Err()
			}
			k := it.Item().Key()
			if len(k) < len(prefix)+8 || !bytes.HasPrefix(k, prefix) {
				break
			}
			uid := binary.BigEndian.Uint64(k[len(k)-8:])
			if uid < lo {
				continue
			}
			if hasMax && uid > hi {
				break
			}
			uids = append(uids, uid)
			if singleType && limit > 0 && len(uids) >= limit {
				break
			}
		}
		it.Close()
	}

	if !singleType && len(uids) > 1 {
		sort.Slice(uids, func(i, j int) bool { return uids[i] < uids[j] })
		uniq := uids[:0]
		for _, u := range uids {
			if len(uniq) == 0 || uniq[len(uniq)-1] != u {
				uniq = append(uniq, u)
			}
		}
		uids = uniq
		if limit > 0 && len(uids) > limit {
			uids = uids[:limit]
		}
	}
	return uids, nil
}

// deletePrefixBatched removes all keys matching `prefix` in bounded 1024-key transactions
// so dropping a type never exceeds TiKV transaction size limits.
func (s *Store) deletePrefixBatched(ctx context.Context, ns uint32, prefix []byte) error {
	const batchLimit = 1024
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		txn := s.Begin(ns, true)
		it := txn.kvTxn.NewIterator(x.KVIterOpts{
			Prefix:         prefix,
			PrefetchValues: false,
			PrefetchSize:   batchLimit,
			KeyOnly:        true,
		})
		var keys [][]byte
		for it.Seek(prefix); it.Valid() && len(keys) < batchLimit; it.Next() {
			k := it.Item().Key()
			if !bytes.HasPrefix(k, prefix) {
				break
			}
			cp := make([]byte, len(k))
			copy(cp, k)
			keys = append(keys, cp)
		}
		it.Close()
		if len(keys) == 0 {
			txn.Discard()
			return nil
		}
		for _, k := range keys {
			if err := txn.kvTxn.Delete(k); err != nil {
				txn.Discard()
				return err
			}
		}
		if err := txn.Commit(ctx); err != nil {
			txn.Discard()
			return err
		}
		if len(keys) < batchLimit {
			return nil
		}
	}
}

// DropType deletes all packed Node Row KVs plus any Catalog-registered secondary indexes
// and UniqueKeys for `typeName` in namespace `ns` using bounded batches.
func (s *Store) DropType(ctx context.Context, ns uint32, typeName string) error {
	typeID := flat.TypeNameToTypeID(typeName)
	if err := s.deletePrefixBatched(ctx, ns, flat.NodeTypePrefix(0, ns, typeID)); err != nil {
		return err
	}
	if catSchema, ok := DefaultCatalog().GetSchema(ns, typeID); ok {
		for _, f := range catSchema.Fields {
			if f.Predicate == "" {
				continue
			}
			attrID := flat.PredicateToAttrID(f.Predicate)
			if len(f.Tokenizers) > 0 {
				if err := s.deletePrefixBatched(ctx, ns, flat.IndexAttrPrefix(0, ns, attrID)); err != nil {
					return err
				}
				if hasOrderedTokenizerNames(f.Tokenizers) {
					if err := s.deletePrefixBatched(ctx, ns, flat.IndexAttrPrefix(0, ns, flat.NullIndexAttrID(f.Predicate))); err != nil {
						return err
					}
				}
			}
			if f.Unique {
				uPfx := flat.EncodeUniqueKey(0, ns, attrID, nil)
				if err := s.deletePrefixBatched(ctx, ns, uPfx); err != nil {
					return err
				}
			}
		}
		for _, cidx := range catSchema.CompositeIndexes {
			cAttrID := flat.CompositeAttrID(typeName, cidx.Name)
			if err := s.deletePrefixBatched(ctx, ns, flat.IndexAttrPrefix(0, ns, cAttrID)); err != nil {
				return err
			}
			if cidx.Unique {
				uPfx := flat.EncodeUniqueKey(0, ns, cAttrID, nil)
				if err := s.deletePrefixBatched(ctx, ns, uPfx); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

var nullIndexToken = []byte{0x00}

func hasOrderedTokenizer(tks []tok.Tokenizer) bool {
	for _, tk := range tks {
		switch tk.Identifier() {
		case tok.IdentExact, tok.IdentInt, tok.IdentFloat, tok.IdentBool,
			tok.IdentYear, tok.IdentMonth, tok.IdentDay, tok.IdentHour:
			return true
		}
	}
	return false
}

func hasOrderedTokenizerNames(names []string) bool {
	for _, n := range names {
		switch n {
		case "exact", "int", "float", "bool", "year", "month", "day", "hour":
			return true
		}
	}
	return false
}

// inferTypeNameFromAttr extracts "<TypeName>" from "<TypeName>.<fieldName>".
func inferTypeNameFromAttr(rawAttr string) string {
	if idx := strings.IndexByte(rawAttr, '.'); idx > 0 {
		return rawAttr[:idx]
	}
	return ""
}
