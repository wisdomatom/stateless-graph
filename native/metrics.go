package native

import "sync/atomic"

// EngineMetrics tracks lock-free runtime counters for the native Flat Storage
// and Per-Schema Active Catalog engine.
type EngineMetrics struct {
	CatalogLeaseHits      atomic.Int64
	CatalogLeaseRefreshes atomic.Int64
	CatalogDiffsSynced    atomic.Int64
	CatalogDiffsCompacted atomic.Int64
	RowBarrierSyncs       atomic.Int64
	BackfillRowsTotal     atomic.Int64
	NodeRowsWritten       atomic.Int64
	NodeRowsDeleted       atomic.Int64
	CompositeScansTotal   atomic.Int64
	CoveringScansTotal    atomic.Int64
	VectorCacheHits       atomic.Int64
	VectorCacheMisses     atomic.Int64
	OrderDrivenScansTotal atomic.Int64
}

// GlobalMetrics is the process-wide metrics singleton.
var GlobalMetrics = &EngineMetrics{}

// Snapshot returns a point-in-time map of all engine counters for Prometheus / diagnostics.
func (m *EngineMetrics) Snapshot() map[string]int64 {
	return map[string]int64{
		"catalog_lease_hits":       m.CatalogLeaseHits.Load(),
		"catalog_lease_refreshes":  m.CatalogLeaseRefreshes.Load(),
		"catalog_diffs_synced":     m.CatalogDiffsSynced.Load(),
		"catalog_diffs_compacted":  m.CatalogDiffsCompacted.Load(),
		"row_barrier_syncs":        m.RowBarrierSyncs.Load(),
		"backfill_rows_total":      m.BackfillRowsTotal.Load(),
		"node_rows_written":        m.NodeRowsWritten.Load(),
		"node_rows_deleted":        m.NodeRowsDeleted.Load(),
		"composite_scans_total":    m.CompositeScansTotal.Load(),
		"covering_scans_total":     m.CoveringScansTotal.Load(),
		"vector_cache_hits":        m.VectorCacheHits.Load(),
		"vector_cache_misses":      m.VectorCacheMisses.Load(),
		"order_driven_scans_total": m.OrderDrivenScansTotal.Load(),
	}
}
