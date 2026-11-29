package native

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"sync"
	"sync/atomic"
	"time"

	"github.com/pkg/errors"
	"google.golang.org/protobuf/proto"

	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

const (
	catalogTagSchema  byte = 0x01
	catalogTagDiff    byte = 0x02
	catalogTagVersion byte = 0xFF

	DefaultCatalogLease = 5 * time.Second
)

// CatalogFieldState tracks Google F1 / TiDB online DDL field visibility states.
type CatalogFieldState string

const (
	FieldStatePublic    CatalogFieldState = "public"
	FieldStateWriteOnly CatalogFieldState = "write_only"
	FieldStateDeleteOnly CatalogFieldState = "delete_only"
)

// CatalogField is the unified structured physical definition of a single predicate/field.
type CatalogField struct {
	Predicate    string            `json:"predicate"`
	ValueType    string            `json:"valueType"`
	List         bool              `json:"list,omitempty"`
	Tokenizers   []string          `json:"tokenizers,omitempty"`
	Unique       bool              `json:"unique,omitempty"`
	Upsert       bool              `json:"upsert,omitempty"`
	Reverse      bool              `json:"reverse,omitempty"`
	VectorMetric string            `json:"vectorMetric,omitempty"`
	State        CatalogFieldState `json:"state,omitempty"`
}

// CatalogCompositeIndex defines a multi-column order-preserving composite index
// (reusing KeyTypeIndex via a deterministic virtual CompositeAttrID).
type CatalogCompositeIndex struct {
	Name   string            `json:"name"`
	Fields []string          `json:"fields"`
	Unique bool              `json:"unique,omitempty"`
	State  CatalogFieldState `json:"state,omitempty"`
}

// CatalogSchema is the per-schema descriptor stored as its own independent KV
// under `__catalog.schema.<TypeID>` (O(1) per schema, scales to 1M+ schemas).
type CatalogSchema struct {
	TypeName         string                  `json:"typeName"`
	TypeID           uint32                  `json:"typeID"`
	Version          uint64                  `json:"version"`
	IsInterface      bool                    `json:"isInterface,omitempty"`
	Fields           []CatalogField          `json:"fields"`
	CompositeIndexes []CatalogCompositeIndex `json:"compositeIndexes,omitempty"`
	GraphQLJSON      json.RawMessage         `json:"graphqlJson,omitempty"`
}

// CatalogDiff is a tiny incremental change log entry stored under `__catalog.diff.<ver>`.
type CatalogDiff struct {
	Version  uint64   `json:"version"`
	Action   string   `json:"action"` // "upsert" | "drop"
	TypeIDs  []uint32 `json:"typeIDs"`
	TypeNames []string `json:"typeNames"`
}

func encodeCatalogVersionKey(ns uint32) []byte {
	buf := make([]byte, 11)
	binary.BigEndian.PutUint16(buf[0:2], 0)
	binary.BigEndian.PutUint32(buf[2:6], ns)
	buf[6] = flat.KeyTypeSchema
	buf[7] = catalogTagVersion
	buf[8] = catalogTagVersion
	buf[9] = catalogTagVersion
	buf[10] = catalogTagVersion
	return buf
}

func encodeCatalogSchemaKey(ns uint32, typeID uint32) []byte {
	buf := make([]byte, 12)
	binary.BigEndian.PutUint16(buf[0:2], 0)
	binary.BigEndian.PutUint32(buf[2:6], ns)
	buf[6] = flat.KeyTypeSchema
	buf[7] = catalogTagSchema
	binary.BigEndian.PutUint32(buf[8:12], typeID)
	return buf
}

func encodeCatalogDiffKey(ns uint32, ver uint64) []byte {
	buf := make([]byte, 16)
	binary.BigEndian.PutUint16(buf[0:2], 0)
	binary.BigEndian.PutUint32(buf[2:6], ns)
	buf[6] = flat.KeyTypeSchema
	buf[7] = catalogTagDiff
	binary.BigEndian.PutUint64(buf[8:16], ver)
	return buf
}

func catalogSchemaPrefix(ns uint32) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint16(buf[0:2], 0)
	binary.BigEndian.PutUint32(buf[2:6], ns)
	buf[6] = flat.KeyTypeSchema
	buf[7] = catalogTagSchema
	return buf
}

func catalogDiffPrefix(ns uint32) []byte {
	buf := make([]byte, 8)
	binary.BigEndian.PutUint16(buf[0:2], 0)
	binary.BigEndian.PutUint32(buf[2:6], ns)
	buf[6] = flat.KeyTypeSchema
	buf[7] = catalogTagDiff
	return buf
}

type nsCatalogState struct {
	localVersion  atomic.Uint64
	leaseExpireAt atomic.Int64 // unix nanos
	syncMu        sync.Mutex
	schemas       sync.Map // typeID (uint32) -> *CatalogSchema
}

// CatalogManager manages per-schema Active Catalog caching, Lease validation,
// incremental SchemaDiff hot-sync, and Row SchemaVer barriers.
type CatalogManager struct {
	mu              sync.RWMutex
	namespaces      map[uint32]*nsCatalogState
	leaseDuration   time.Duration
	onSchemaChanged func(ns uint32, diffs []CatalogDiff)
}

var defaultCatalog = &CatalogManager{
	namespaces:    make(map[uint32]*nsCatalogState),
	leaseDuration: DefaultCatalogLease,
}

// DefaultCatalog returns the global active CatalogManager singleton.
func DefaultCatalog() *CatalogManager {
	return defaultCatalog
}

func (cm *CatalogManager) getNS(ns uint32) *nsCatalogState {
	cm.mu.RLock()
	st, ok := cm.namespaces[ns]
	cm.mu.RUnlock()
	if ok {
		return st
	}
	cm.mu.Lock()
	defer cm.mu.Unlock()
	if st, ok = cm.namespaces[ns]; ok {
		return st
	}
	st = &nsCatalogState{}
	cm.namespaces[ns] = st
	return st
}

// SetOnSchemaChanged registers a callback invoked whenever incremental diffs are applied.
func (cm *CatalogManager) SetOnSchemaChanged(fn func(ns uint32, diffs []CatalogDiff)) {
	cm.mu.Lock()
	cm.onSchemaChanged = fn
	cm.mu.Unlock()
}

// LocalVersion returns the locally cached SchemaVersion for namespace ns (lock-free).
func (cm *CatalogManager) LocalVersion(ns uint32) uint64 {
	return cm.getNS(ns).localVersion.Load()
}

// GetSchema returns the cached CatalogSchema for (ns, typeID), if present.
func (cm *CatalogManager) GetSchema(ns uint32, typeID uint32) (*CatalogSchema, bool) {
	if v, ok := cm.getNS(ns).schemas.Load(typeID); ok {
		if sc, ok2 := v.(*CatalogSchema); ok2 {
			return sc, true
		}
	}
	return nil, false
}

// ListSchemas returns all locally cached CatalogSchemas for namespace ns.
func (cm *CatalogManager) ListSchemas(ns uint32) []*CatalogSchema {
	var out []*CatalogSchema
	cm.getNS(ns).schemas.Range(func(_, v any) bool {
		if sc, ok := v.(*CatalogSchema); ok && sc != nil {
			out = append(out, sc)
		}
		return true
	})
	return out
}

// IsFieldIndexQueryable returns false if the field is currently in an Online DDL
// non-public state (`write_only` or `delete_only`), preventing queries from reading
// an incomplete index before backfill finishes.
func (cm *CatalogManager) IsFieldIndexQueryable(ns uint32, typeName, predicate string) bool {
	sc, ok := cm.GetSchema(ns, flat.TypeNameToTypeID(typeName))
	if !ok {
		return true
	}
	for _, f := range sc.Fields {
		if f.Predicate == predicate {
			return f.State != FieldStateWriteOnly && f.State != FieldStateDeleteOnly
		}
	}
	return true
}

// ResetLocalForTest overrides local version/lease (used in multi-instance sync tests).
func (cm *CatalogManager) ResetLocalForTest(ns uint32, ver uint64, clearPredicates ...string) {
	st := cm.getNS(ns)
	st.localVersion.Store(ver)
	st.leaseExpireAt.Store(0)
	st.schemas.Range(func(k, _ any) bool {
		st.schemas.Delete(k)
		return true
	})
	for _, pred := range clearPredicates {
		fullAttr := x.NamespaceAttr(uint64(ns), pred)
		schema.State().Delete(fullAttr, 0)
	}
}

func (cm *CatalogManager) renewLease(st *nsCatalogState) {
	st.leaseExpireAt.Store(time.Now().Add(cm.leaseDuration).UnixNano())
}

// EnsureLease verifies the local schema lease is still valid (0 RPC on hot path).
// If expired (e.g. after a GC pause or cold start), it synchronously refreshes from TiKV.
func (cm *CatalogManager) EnsureLease(ctx context.Context, store *Store, ns uint32) error {
	if store == nil {
		return nil
	}
	st := cm.getNS(ns)
	if time.Now().UnixNano() < st.leaseExpireAt.Load() {
		GlobalMetrics.CatalogLeaseHits.Add(1)
		return nil
	}
	GlobalMetrics.CatalogLeaseRefreshes.Add(1)
	_, err := cm.SyncCatalog(ctx, store, ns)
	return err
}

// EnsureVersion guarantees the local Catalog is at least `minVer` (0 RPC on hot path).
// Called automatically by UpdateNodeRow / DeleteNodeRow whenever a row carries a newer SchemaVer.
func (cm *CatalogManager) EnsureVersion(ctx context.Context, store *Store, ns uint32, minVer uint64) error {
	if store == nil || minVer == 0 {
		return nil
	}
	st := cm.getNS(ns)
	if st.localVersion.Load() >= minVer {
		return nil
	}
	_, err := cm.SyncCatalog(ctx, store, ns)
	return err
}

// PublishSchemas atomically publishes one or more structured CatalogSchemas into TiKV:
//   - Increments `__catalog.version`
//   - Writes each `__catalog.schema.<TypeID>` independently (O(1) per schema, no monolithic JSON!)
//   - Appends a tiny `__catalog.diff.<ver>` entry
//   - Directly applies structured fields into `schema.State()` (zero Dgraph text parsing!)
func (cm *CatalogManager) PublishSchemas(ctx context.Context, store *Store, ns uint32, schemas []CatalogSchema) (uint64, error) {
	if store == nil || len(schemas) == 0 {
		return cm.LocalVersion(ns), nil
	}
	st := cm.getNS(ns)
	st.syncMu.Lock()
	defer st.syncMu.Unlock()

	txn := store.Begin(ns, true)
	defer txn.Discard()

	verKey := encodeCatalogVersionKey(ns)
	var curVer uint64
	if item, err := txn.kvTxn.Get(verKey); err == nil {
		if vb, verr := item.ValueCopy(nil); verr == nil && len(vb) == 8 {
			curVer = binary.BigEndian.Uint64(vb)
		}
	}
	newVer := curVer + 1
	var verBuf [8]byte
	binary.BigEndian.PutUint64(verBuf[:], newVer)
	if err := txn.kvTxn.Set(verKey, verBuf[:]); err != nil {
		return 0, err
	}

	diff := CatalogDiff{
		Version:   newVer,
		Action:    "upsert",
		TypeIDs:   make([]uint32, 0, len(schemas)),
		TypeNames: make([]string, 0, len(schemas)),
	}

	for i := range schemas {
		sc := schemas[i]
		if sc.TypeID == 0 {
			sc.TypeID = flat.TypeNameToTypeID(sc.TypeName)
		}
		sc.Version = newVer
		payload, err := json.Marshal(&sc)
		if err != nil {
			return 0, err
		}
		if err := txn.kvTxn.Set(encodeCatalogSchemaKey(ns, sc.TypeID), payload); err != nil {
			return 0, err
		}
		diff.TypeIDs = append(diff.TypeIDs, sc.TypeID)
		diff.TypeNames = append(diff.TypeNames, sc.TypeName)

		// Also persist structured pb.SchemaUpdate under legacy KeyTypeSchema for cold-start schema.Init compatibility.
		for _, f := range sc.Fields {
			su := catalogFieldToPBSchemaUpdate(ns, f)
			if su == nil {
				continue
			}
			suBytes, merr := proto.Marshal(su)
			if merr == nil {
				attrID := flat.PredicateToAttrID(f.Predicate)
				_ = txn.kvTxn.Set(flat.EncodeSchemaKey(ns, attrID), suBytes)
			}
		}
	}

	diffBytes, err := json.Marshal(&diff)
	if err != nil {
		return 0, err
	}
	if err := txn.kvTxn.Set(encodeCatalogDiffKey(ns, newVer), diffBytes); err != nil {
		return 0, err
	}

	if err := txn.Commit(ctx); err != nil {
		return 0, err
	}

	// Apply to local in-memory schema.State() immediately.
	for i := range schemas {
		scCopy := schemas[i]
		if scCopy.TypeID == 0 {
			scCopy.TypeID = flat.TypeNameToTypeID(scCopy.TypeName)
		}
		scCopy.Version = newVer
		applyCatalogSchemaLocal(ns, &scCopy)
		st.schemas.Store(scCopy.TypeID, &scCopy)
	}
	st.localVersion.Store(newVer)
	cm.renewLease(st)
	return newVer, nil
}

// SyncCatalog performs O(Delta) incremental synchronization from TiKV.
// If remote version == local version, it does 1 Get and refreshes the lease.
// If remote version > local version, it fetches ONLY the diffs and modified schemas.
func (cm *CatalogManager) SyncCatalog(ctx context.Context, store *Store, ns uint32) ([]CatalogDiff, error) {
	if store == nil {
		return nil, nil
	}
	st := cm.getNS(ns)
	st.syncMu.Lock()
	defer st.syncMu.Unlock()

	rTxn, cleanup := store.readKVTxn(ctx)
	defer cleanup()

	verKey := encodeCatalogVersionKey(ns)
	var remoteVer uint64
	if item, err := rTxn.Get(verKey); err == nil {
		if vb, verr := item.ValueCopy(nil); verr == nil && len(vb) == 8 {
			remoteVer = binary.BigEndian.Uint64(vb)
		}
	}

	localVer := st.localVersion.Load()
	if remoteVer <= localVer {
		cm.renewLease(st)
		return nil, nil
	}

	var diffs []CatalogDiff
	if localVer == 0 {
		// Cold start: scan all per-schema KVs directly in 1 pass instead of replaying historical diffs.
		schemaPrefix := catalogSchemaPrefix(ns)
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         schemaPrefix,
			PrefetchValues: true,
			PrefetchSize:   128,
		})
		var typeIDs []uint32
		var typeNames []string
		for it.Seek(schemaPrefix); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) != 12 || !bytes.HasPrefix(k, schemaPrefix) {
				break
			}
			raw, err := it.Item().ValueCopy(nil)
			if err != nil || len(raw) == 0 {
				continue
			}
			var sc CatalogSchema
			if uerr := json.Unmarshal(raw, &sc); uerr == nil {
				applyCatalogSchemaLocal(ns, &sc)
				st.schemas.Store(sc.TypeID, &sc)
				typeIDs = append(typeIDs, sc.TypeID)
				typeNames = append(typeNames, sc.TypeName)
			}
		}
		it.Close()
		if len(typeIDs) > 0 {
			diffs = append(diffs, CatalogDiff{
				Version:   remoteVer,
				Action:    "upsert",
				TypeIDs:   typeIDs,
				TypeNames: typeNames,
			})
		}
	} else {
		// Warm incremental sync: scan ONLY diffs in (localVer, remoteVer] and BatchGet modified schemas.
		// If intermediate diffs were compacted by GC (first diff version > localVer+1), fall back to full prefix scan.
		diffPrefix := catalogDiffPrefix(ns)
		startKey := encodeCatalogDiffKey(ns, localVer+1)
		it := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         diffPrefix,
			PrefetchValues: true,
			PrefetchSize:   64,
		})
		affectedTypeIDs := make(map[uint32]struct{})
		needFullFallback := false
		firstSeen := false
		for it.Seek(startKey); it.Valid(); it.Next() {
			k := it.Item().Key()
			if len(k) != 16 || !bytes.HasPrefix(k, diffPrefix) {
				break
			}
			ver := binary.BigEndian.Uint64(k[8:16])
			if ver > remoteVer {
				break
			}
			if !firstSeen {
				firstSeen = true
				if ver > localVer+1 {
					needFullFallback = true
					break
				}
			}
			raw, err := it.Item().ValueCopy(nil)
			if err != nil {
				continue
			}
			var d CatalogDiff
			if uerr := json.Unmarshal(raw, &d); uerr == nil {
				diffs = append(diffs, d)
				for _, tid := range d.TypeIDs {
					affectedTypeIDs[tid] = struct{}{}
				}
			}
		}
		it.Close()
		if !firstSeen && remoteVer > localVer {
			needFullFallback = true
		}

		if needFullFallback {
			diffs = nil
			schemaPrefix := catalogSchemaPrefix(ns)
			sit := rTxn.NewIterator(x.KVIterOpts{
				Prefix:         schemaPrefix,
				PrefetchValues: true,
				PrefetchSize:   128,
			})
			var typeIDs []uint32
			var typeNames []string
			for sit.Seek(schemaPrefix); sit.Valid(); sit.Next() {
				k := sit.Item().Key()
				if len(k) != 12 || !bytes.HasPrefix(k, schemaPrefix) {
					break
				}
				raw, err := sit.Item().ValueCopy(nil)
				if err != nil || len(raw) == 0 {
					continue
				}
				var sc CatalogSchema
				if uerr := json.Unmarshal(raw, &sc); uerr == nil {
					applyCatalogSchemaLocal(ns, &sc)
					st.schemas.Store(sc.TypeID, &sc)
					typeIDs = append(typeIDs, sc.TypeID)
					typeNames = append(typeNames, sc.TypeName)
				}
			}
			sit.Close()
			if len(typeIDs) > 0 {
				diffs = append(diffs, CatalogDiff{
					Version:   remoteVer,
					Action:    "upsert",
					TypeIDs:   typeIDs,
					TypeNames: typeNames,
				})
			}
		} else if len(affectedTypeIDs) > 0 {
			// BatchGet ONLY the affected per-schema descriptors!
			keys := make([][]byte, 0, len(affectedTypeIDs))
			for tid := range affectedTypeIDs {
				keys = append(keys, encodeCatalogSchemaKey(ns, tid))
			}
			resMap, err := rTxn.BatchGet(keys)
			if err != nil {
				return nil, errors.Wrap(err, "catalog: batch get modified schemas")
			}
			for _, k := range keys {
				raw, ok := resMap[string(k)]
				if !ok || len(raw) == 0 {
					continue
				}
				var sc CatalogSchema
				if uerr := json.Unmarshal(raw, &sc); uerr == nil {
					applyCatalogSchemaLocal(ns, &sc)
					st.schemas.Store(sc.TypeID, &sc)
				}
			}
		}
	}

	if len(diffs) > 0 {
		GlobalMetrics.CatalogDiffsSynced.Add(int64(len(diffs)))
	}

	st.localVersion.Store(remoteVer)
	cm.renewLease(st)

	cm.mu.RLock()
	cb := cm.onSchemaChanged
	cm.mu.RUnlock()
	if cb != nil && len(diffs) > 0 {
		cb(ns, diffs)
	}
	return diffs, nil
}

// StartBackgroundSync starts a lightweight background loop that polls `__catalog.version`
// every `interval` (e.g. 1s) to keep the local Lease fresh and pull incremental diffs.
func (cm *CatalogManager) StartBackgroundSync(ctx context.Context, store *Store, ns uint32, interval time.Duration) {
	if interval <= 0 {
		interval = time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				_, _ = cm.SyncCatalog(ctx, store, ns)
			}
		}
	}()
}

func applyCatalogSchemaLocal(ns uint32, sc *CatalogSchema) {
	for _, f := range sc.Fields {
		su := catalogFieldToPBSchemaUpdate(ns, f)
		if su == nil {
			continue
		}
		fullAttr := x.NamespaceAttr(uint64(ns), f.Predicate)
		schema.State().Set(fullAttr, su)
	}
}

func catalogFieldToPBSchemaUpdate(ns uint32, f CatalogField) *pb.SchemaUpdate {
	if f.Predicate == "" {
		return nil
	}
	tid, ok := types.TypeForName(f.ValueType)
	if !ok {
		tid = types.StringID
	}
	su := &pb.SchemaUpdate{
		Predicate: x.NamespaceAttr(uint64(ns), f.Predicate),
		ValueType: pb.Posting_ValType(tid),
		List:      f.List,
		Upsert:    f.Upsert,
		Unique:    f.Unique,
	}
	if f.Reverse {
		su.Directive = pb.SchemaUpdate_REVERSE
	}
	if len(f.Tokenizers) > 0 {
		var normalToks []string
		var vecSpecs []*pb.VectorIndexSpec
		for _, tk := range f.Tokenizers {
			if tk == "hnsw" {
				metric := f.VectorMetric
				if metric == "" {
					metric = "cosine"
				}
				vecSpecs = append(vecSpecs, &pb.VectorIndexSpec{
					Name: "hnsw",
					Options: []*pb.OptionPair{
						{Key: "metric", Value: metric},
					},
				})
			} else {
				normalToks = append(normalToks, tk)
			}
		}
		su.Tokenizer = normalToks
		su.IndexSpecs = vecSpecs
		if len(normalToks) > 0 || len(vecSpecs) > 0 {
			su.Directive = pb.SchemaUpdate_INDEX
		}
	}
	return su
}

// PublishSchemas is a convenience method on *Store delegating to DefaultCatalog().
func (s *Store) PublishSchemas(ctx context.Context, ns uint32, schemas []CatalogSchema) (uint64, error) {
	return DefaultCatalog().PublishSchemas(ctx, s, ns, schemas)
}

// SyncCatalog is a convenience method on *Store delegating to DefaultCatalog().
func (s *Store) SyncCatalog(ctx context.Context, ns uint32) ([]CatalogDiff, error) {
	return DefaultCatalog().SyncCatalog(ctx, s, ns)
}

// CompactDiffs garbage-collects historical `__catalog.diff.<ver>` entries older than
// (currentVersion - keepLast). Instances that lag beyond the retention window automatically
// fall back to a single prefix scan of `__catalog.schema.*` on their next SyncCatalog.
func (cm *CatalogManager) CompactDiffs(ctx context.Context, store *Store, ns uint32, keepLast uint64) (int64, error) {
	if store == nil || keepLast == 0 {
		return 0, nil
	}
	rTxn, cleanup := store.readKVTxn(ctx)
	var curVer uint64
	if item, err := rTxn.Get(encodeCatalogVersionKey(ns)); err == nil {
		if vb, verr := item.ValueCopy(nil); verr == nil && len(vb) == 8 {
			curVer = binary.BigEndian.Uint64(vb)
		}
	}
	if curVer <= keepLast {
		cleanup()
		return 0, nil
	}
	cutoff := curVer - keepLast
	diffPrefix := catalogDiffPrefix(ns)
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         diffPrefix,
		PrefetchValues: false,
		KeyOnly:        true,
	})
	var keysToDelete [][]byte
	for it.Seek(diffPrefix); it.Valid(); it.Next() {
		k := it.Item().Key()
		if len(k) != 16 || !bytes.HasPrefix(k, diffPrefix) {
			break
		}
		ver := binary.BigEndian.Uint64(k[8:16])
		if ver > cutoff {
			break
		}
		cp := make([]byte, len(k))
		copy(cp, k)
		keysToDelete = append(keysToDelete, cp)
	}
	it.Close()
	cleanup()

	if len(keysToDelete) == 0 {
		return 0, nil
	}
	wTxn := store.Begin(ns, true)
	defer wTxn.Discard()
	for _, k := range keysToDelete {
		if err := wTxn.kvTxn.Delete(k); err != nil {
			return 0, err
		}
	}
	if err := wTxn.Commit(ctx); err != nil {
		return 0, err
	}
	deleted := int64(len(keysToDelete))
	GlobalMetrics.CatalogDiffsCompacted.Add(deleted)
	return deleted, nil
}
