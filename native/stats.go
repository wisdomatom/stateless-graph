package native

import (
	"bytes"
	"context"
	"sync"
	"time"

	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/x"
)

// PredicateStats stores lightweight cardinality statistics for a single indexed predicate.
type PredicateStats struct {
	SampledEntries int
	DistinctTokens int
	EstimatedNDV   float64
	UpdatedAt      time.Time
}

// TableStats stores lightweight CBO statistics for a single type in a namespace.
type TableStats struct {
	Namespace  uint32
	TypeName   string
	RowCount   int64
	Predicates map[string]*PredicateStats // key: rawAttr ("Type.field")
	UpdatedAt  time.Time
}

// StatsCache maintains lightweight, bounded-overhead table & index statistics for CBO planning.
type StatsCache struct {
	mu     sync.RWMutex
	tables map[statsKey]*TableStats
	ttl    time.Duration
}

type statsKey struct {
	ns       uint32
	typeName string
}

var defaultStatsCache = &StatsCache{
	tables: make(map[statsKey]*TableStats),
	ttl:    60 * time.Second,
}

// DefaultStats returns the process-wide lightweight CBO statistics cache.
func DefaultStats() *StatsCache {
	return defaultStatsCache
}

// GetTableStats returns cached statistics for (ns, typeName), or nil if not yet collected.
func (sc *StatsCache) GetTableStats(ns uint32, typeName string) *TableStats {
	sc.mu.RLock()
	st := sc.tables[statsKey{ns: ns, typeName: typeName}]
	sc.mu.RUnlock()
	return st
}

// EstimateEqRows estimates how many rows an equality predicate `rawAttr = val` will match.
// Returns (estimatedRows, hasStats).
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

// CollectTableStats samples row count (capped KeyOnly scan) and distinct token NDV for the
// specified indexed predicates (up to sampleLimit keys per index, zero row value fetches).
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
			// IndexKey layout: [Shard:2][NS:4][KeyType:1][AttrID:4][Token...][0x00][UID:8]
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
		// Linearly extrapolate NDV if the index was truncated at sampleLimit.
		estNDV := float64(distinct)
		if sampled >= sampleLimit && rowCount > int64(sampled) {
			// Good-Turing-inspired conservative scaling: scale by distinct/sampled ratio.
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
	defaultStatsCache.mu.Lock()
	defaultStatsCache.tables[statsKey{ns: ns, typeName: typeName}] = st
	defaultStatsCache.mu.Unlock()
	return st, nil
}
