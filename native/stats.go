package native

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/x"
)

const (
	statsMaxCachedTables  = 4096 // ~4MB memory ceiling regardless of 500k+ total schemas
	statsLoadQueueCap     = 256  // non-blocking hot-table lazy-load queue
	statsMaxTablesPerTick = 20   // hard per-tick IO budget
	statsMinDirtyRows     = 500  // minimum mutations before auto-recollect
	statsDirtyRatio       = 0.20 // 20% change threshold (TiDB-style auto-analyze)
	statsLeaseTTL         = 2 * time.Minute
	statsFreshTTL         = 10 * time.Minute
)

// PredicateStats stores lightweight cardinality statistics for a single indexed predicate.
type PredicateStats struct {
	SampledEntries int       `json:"sampledEntries"`
	DistinctTokens int       `json:"distinctTokens"`
	EstimatedNDV   float64   `json:"estimatedNdv"`
	UpdatedAt      time.Time `json:"updatedAt"`
}

// TableStats stores lightweight CBO statistics for a single type in a namespace.
type TableStats struct {
	Namespace  uint32                     `json:"namespace"`
	TypeName   string                     `json:"typeName"`
	RowCount   int64                      `json:"rowCount"`
	Predicates map[string]*PredicateStats `json:"predicates"` // key: rawAttr ("Type.field")
	UpdatedAt  time.Time                  `json:"updatedAt"`
}

type statsLease struct {
	HolderID string    `json:"holderId"`
	ExpireAt time.Time `json:"expireAt"`
}

type statsKey struct {
	ns       uint32
	typeName string
}

const statsMissTTL = 60 * time.Second

// StatsCache maintains bounded, O(hot-table) CBO statistics in memory.
// Never iterates all schemas; safely supports 500,000+ tables with fixed memory & IO.
type StatsCache struct {
	mu     sync.RWMutex
	tables map[statsKey]*TableStats

	dirtyMu sync.Mutex
	dirty   map[statsKey]*atomic.Int64

	missMu   sync.Mutex
	lastMiss map[statsKey]time.Time

	loadQueue chan statsKey
	workerOn  atomic.Bool
}

var defaultStatsCache = &StatsCache{
	tables:    make(map[statsKey]*TableStats, 64),
	dirty:     make(map[statsKey]*atomic.Int64, 64),
	lastMiss:  make(map[statsKey]time.Time, 64),
	loadQueue: make(chan statsKey, statsLoadQueueCap),
}

// DefaultStats returns the process-wide lightweight CBO statistics cache.
func DefaultStats() *StatsCache {
	return defaultStatsCache
}

// RecordTableMutation records a write/delete on (ns, typeName) with near-zero hot-path overhead.
// Only active mutated tables enter the bounded dirty map; cold tables cost 0 CPU/memory/IO.
func (sc *StatsCache) RecordTableMutation(ns uint32, typeName string, delta int64) {
	if typeName == "" || delta <= 0 {
		return
	}
	k := statsKey{ns: ns, typeName: typeName}
	sc.dirtyMu.Lock()
	cnt, ok := sc.dirty[k]
	if !ok {
		if len(sc.dirty) >= statsMaxCachedTables {
			sc.dirtyMu.Unlock()
			return
		}
		cnt = &atomic.Int64{}
		sc.dirty[k] = cnt
	}
	sc.dirtyMu.Unlock()
	cnt.Add(delta)
}

func (sc *StatsCache) getCached(ns uint32, typeName string) *TableStats {
	k := statsKey{ns: ns, typeName: typeName}
	sc.mu.RLock()
	st := sc.tables[k]
	sc.mu.RUnlock()
	return st
}

// GetTableStats returns cached statistics for (ns, typeName) in O(1) with 0 IO on the hot path.
// On cache miss, if the background worker is running, it enqueues a deduplicated non-blocking lazy load
// (throttled to at most once per statsMissTTL per missing table to prevent hot-loop KV polling).
func (sc *StatsCache) GetTableStats(ns uint32, typeName string) *TableStats {
	st := sc.getCached(ns, typeName)
	if st == nil && sc.workerOn.Load() {
		k := statsKey{ns: ns, typeName: typeName}
		now := time.Now()
		shouldEnqueue := false
		sc.missMu.Lock()
		if last, ok := sc.lastMiss[k]; !ok || now.Sub(last) >= statsMissTTL {
			if len(sc.lastMiss) >= statsMaxCachedTables {
				clear(sc.lastMiss)
			}
			sc.lastMiss[k] = now
			shouldEnqueue = true
		}
		sc.missMu.Unlock()
		if shouldEnqueue {
			// Non-blocking enqueue: drop immediately if full (never blocks query hot path).
			select {
			case sc.loadQueue <- k:
			default:
			}
		}
	}
	return st
}

func (sc *StatsCache) putTableStats(st *TableStats) {
	if st == nil {
		return
	}
	k := statsKey{ns: st.Namespace, typeName: st.TypeName}
	sc.mu.Lock()
	if len(sc.tables) >= statsMaxCachedTables {
		if _, exists := sc.tables[k]; !exists {
			// Bounded eviction: drop one arbitrary entry to cap memory deterministically.
			for oldK := range sc.tables {
				delete(sc.tables, oldK)
				break
			}
		}
	}
	sc.tables[k] = st
	sc.mu.Unlock()
	sc.missMu.Lock()
	delete(sc.lastMiss, k)
	sc.missMu.Unlock()
}

// EstimateEqRows estimates how many rows an equality predicate `rawAttr = val` will match.
func (sc *StatsCache) EstimateEqRows(ns uint32, typeName, rawAttr string) (float64, bool) {
	st := sc.GetTableStats(ns, typeName)
	if st == nil || st.RowCount <= 0 {
		return 0, false
	}
	if ps, ok := st.Predicates[rawAttr]; ok && ps.EstimatedNDV > 0 {
		est := float64(st.RowCount) / ps.EstimatedNDV
		if est < 1 {
			est = 1
		}
		return est, true
	}
	return 0, false
}

// EstimateTableRows returns the cached row count for (ns, typeName), or (0, false) if unknown.
func (sc *StatsCache) EstimateTableRows(ns uint32, typeName string) (float64, bool) {
	st := sc.GetTableStats(ns, typeName)
	if st == nil || st.RowCount <= 0 {
		return 0, false
	}
	return float64(st.RowCount), true
}

func statsTableKVKey(ns uint32, typeName string) []byte {
	return []byte(fmt.Sprintf("__stats.table.%d.%08x", ns, flat.TypeNameToTypeID(typeName)))
}

func statsLeaseKVKey(ns uint32, typeName string) []byte {
	return []byte(fmt.Sprintf("__stats.lease.%d.%08x", ns, flat.TypeNameToTypeID(typeName)))
}

// LoadTableStatsFromKV fetches the persisted TableStats summary from TiKV/Badger (1 single Get).
func (s *Store) LoadTableStatsFromKV(ctx context.Context, ns uint32, typeName string) (*TableStats, error) {
	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	item, err := rTxn.Get(statsTableKVKey(ns, typeName))
	if err != nil {
		if err == x.ErrKeyNotFound {
			return nil, nil
		}
		return nil, err
	}
	var raw []byte
	if err := item.Value(func(val []byte) error {
		raw = append([]byte(nil), val...)
		return nil
	}); err != nil {
		return nil, err
	}
	var st TableStats
	if err := json.Unmarshal(raw, &st); err != nil {
		return nil, err
	}
	defaultStatsCache.putTableStats(&st)
	return &st, nil
}

// SaveTableStatsToKV persists a TableStats summary into TiKV/Badger so all stateless instances share it.
func (s *Store) SaveTableStatsToKV(ctx context.Context, st *TableStats) error {
	if st == nil {
		return nil
	}
	raw, err := json.Marshal(st)
	if err != nil {
		return err
	}
	wTxn := s.Begin(st.Namespace, true)
	defer wTxn.Discard()
	if err := wTxn.kvTxn.Set(statsTableKVKey(st.Namespace, st.TypeName), raw); err != nil {
		return err
	}
	return wTxn.Commit(ctx)
}

// tryAcquireStatsLease attempts an optimistic CAS lease in TiKV/Badger so strictly ONE
// stateless instance performs index sampling for (ns, typeName) within statsLeaseTTL.
func (s *Store) tryAcquireStatsLease(ctx context.Context, ns uint32, typeName, holderID string) bool {
	key := statsLeaseKVKey(ns, typeName)
	wTxn := s.Begin(ns, true)
	defer wTxn.Discard()

	now := time.Now()
	if item, err := wTxn.kvTxn.Get(key); err == nil && item != nil {
		var raw []byte
		_ = item.Value(func(val []byte) error {
			raw = append([]byte(nil), val...)
			return nil
		})
		var cur statsLease
		if json.Unmarshal(raw, &cur) == nil && cur.ExpireAt.After(now) && cur.HolderID != holderID {
			return false
		}
	}
	next := statsLease{HolderID: holderID, ExpireAt: now.Add(statsLeaseTTL)}
	raw, _ := json.Marshal(next)
	if err := wTxn.kvTxn.Set(key, raw); err != nil {
		return false
	}
	// If another instance concurrently wins the lease, TiKV optimistic commit returns conflict -> false.
	return wTxn.Commit(ctx) == nil
}

// CollectTableStats samples row count (capped KeyOnly scan) and distinct token NDV for the
// specified indexed predicates (up to 2,048 keys per index, zero row value fetches), then
// persists the compact summary to TiKV/Badger for cluster-wide sharing.
func (s *Store) CollectTableStats(ctx context.Context, ns uint32, typeName string, indexedAttrs []string) (*TableStats, error) {
	const maxRowCountScan = 200000
	const sampleLimit = 2048

	rTxn, cleanup := s.readKVTxn(ctx)
	defer cleanup()

	// 1. Count rows (KeyOnly, capped to stay fast on giant tables).
	typeID := flat.TypeNameToTypeID(typeName)
	prefix := flat.NodeTypePrefix(0, ns, typeID)
	it := rTxn.NewIterator(x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
		PrefetchSize:   4096,
		KeyOnly:        true,
	})
	var rowCount int64
	for it.Seek(prefix); it.Valid(); it.Next() {
		if rowCount&1023 == 0 && ctx.Err() != nil {
			it.Close()
			return nil, ctx.Err()
		}
		k := it.Item().Key()
		if len(k) != flat.NodeKeyLen || !bytes.HasPrefix(k, prefix) {
			break
		}
		rowCount++
		if rowCount >= maxRowCountScan {
			break
		}
	}
	it.Close()

	preds := make(map[string]*PredicateStats, len(indexedAttrs))
	now := time.Now()

	// 2. Sample each indexed attribute's KeyOnly entries to estimate NDV.
	for _, rawAttr := range indexedAttrs {
		fullAttr := x.NamespaceAttr(uint64(ns), rawAttr)
		su, ok := schema.State().Get(ctx, fullAttr)
		if !ok || len(su.Tokenizer) == 0 {
			continue
		}
		attrID := flat.PredicateToAttrID(rawAttr)
		attrPrefix := flat.IndexAttrPrefix(0, ns, attrID)

		pit := rTxn.NewIterator(x.KVIterOpts{
			Prefix:         attrPrefix,
			PrefetchValues: false,
			PrefetchSize:   sampleLimit,
			KeyOnly:        true,
		})
		sampled := 0
		distinct := 0
		var lastToken []byte
		for pit.Seek(attrPrefix); pit.Valid(); pit.Next() {
			k := pit.Item().Key()
			if len(k) < 20 || !bytes.HasPrefix(k, attrPrefix) {
				break
			}
			tokBytes := k[11 : len(k)-9]
			if sampled == 0 || !bytes.Equal(tokBytes, lastToken) {
				distinct++
				lastToken = append(lastToken[:0], tokBytes...)
			}
			sampled++
			if sampled >= sampleLimit {
				break
			}
		}
		pit.Close()

		if sampled == 0 {
			continue
		}
		estNDV := float64(distinct)
		if sampled >= sampleLimit && rowCount > int64(sampled) {
			ratio := float64(distinct) / float64(sampled)
			scaled := ratio * float64(rowCount)
			if scaled > estNDV {
				estNDV = scaled
			}
			if estNDV > float64(rowCount) {
				estNDV = float64(rowCount)
			}
		}
		if estNDV < 1 {
			estNDV = 1
		}
		preds[rawAttr] = &PredicateStats{
			SampledEntries: sampled,
			DistinctTokens: distinct,
			EstimatedNDV:   estNDV,
			UpdatedAt:      now,
		}
	}

	st := &TableStats{
		Namespace:  ns,
		TypeName:   typeName,
		RowCount:   rowCount,
		Predicates: preds,
		UpdatedAt:  now,
	}
	defaultStatsCache.putTableStats(st)
	_ = s.SaveTableStatsToKV(ctx, st)
	return st, nil
}

// StartBackgroundStatsSync starts a single low-priority background goroutine that:
//  1. Lazily loads hot-table stats from TiKV/Badger when queried (O(hot tables), never scans all schemas).
//  2. Periodically checks ONLY dirty tables whose mutations exceed threshold (min 500 rows & 20% change),
//     acquires a TiKV CAS lease so strictly ONE stateless instance samples, and yields 50ms between tables.
func (s *Store) StartBackgroundStatsSync(
	ctx context.Context,
	interval time.Duration,
	holderID string,
	resolveIndexedAttrs func(ns uint32, typeName string) []string,
) {
	if interval <= 0 {
		return
	}
	if !defaultStatsCache.workerOn.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer defaultStatsCache.workerOn.Store(false)
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case hotKey := <-defaultStatsCache.loadQueue:
				// Check cache without re-enqueueing (calling GetTableStats here caused an infinite self-enqueue loop!).
				if defaultStatsCache.getCached(hotKey.ns, hotKey.typeName) != nil {
					continue
				}
				tCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
				loaded, _ := s.LoadTableStatsFromKV(tCtx, hotKey.ns, hotKey.typeName)
				cancel()
				if loaded == nil {
					defaultStatsCache.missMu.Lock()
					defaultStatsCache.lastMiss[hotKey] = time.Now()
					defaultStatsCache.missMu.Unlock()
				}
			case <-ticker.C:
				s.processDirtyTablesTick(ctx, holderID, resolveIndexedAttrs)
			}
		}
	}()
}

func (s *Store) processDirtyTablesTick(
	ctx context.Context,
	holderID string,
	resolveIndexedAttrs func(ns uint32, typeName string) []string,
) {
	// Snapshot up to statsMaxTablesPerTick dirty tables (never iterates all schemas).
	type candidate struct {
		key   statsKey
		dirty int64
	}
	var cands []candidate
	defaultStatsCache.dirtyMu.Lock()
	for k, cnt := range defaultStatsCache.dirty {
		d := cnt.Load()
		if d >= statsMinDirtyRows {
			cands = append(cands, candidate{key: k, dirty: d})
			if len(cands) >= statsMaxTablesPerTick {
				break
			}
		}
	}
	defaultStatsCache.dirtyMu.Unlock()

	for _, c := range cands {
		if ctx.Err() != nil {
			return
		}
		tCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		// First check shared persisted stats: if another instance refreshed recently, just adopt it.
		existing, _ := s.LoadTableStatsFromKV(tCtx, c.key.ns, c.key.typeName)
		if existing != nil && time.Since(existing.UpdatedAt) < statsFreshTTL {
			// Check if mutation ratio still warrants refresh
			ratio := float64(c.dirty) / math.Max(float64(existing.RowCount), 1)
			if ratio < statsDirtyRatio {
				cancel()
				continue
			}
		}
		if s.tryAcquireStatsLease(tCtx, c.key.ns, c.key.typeName, holderID) {
			var attrs []string
			if resolveIndexedAttrs != nil {
				attrs = resolveIndexedAttrs(c.key.ns, c.key.typeName)
			}
			if _, err := s.CollectTableStats(tCtx, c.key.ns, c.key.typeName, attrs); err == nil {
				defaultStatsCache.dirtyMu.Lock()
				if cnt, ok := defaultStatsCache.dirty[c.key]; ok {
					cnt.Store(0)
				}
				defaultStatsCache.dirtyMu.Unlock()
			}
		}
		cancel()
		// Yield IO/CPU between tables.
		select {
		case <-ctx.Done():
			return
		case <-time.After(50 * time.Millisecond):
		}
	}
}
