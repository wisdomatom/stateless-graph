package native

import (
	"context"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/wisdomatom/stateless-graph/x"
)

// ExecStats tracks per-request KV resource consumption (reads, scans, writes, bytes, cache hits).
// All counters use lock-free atomics so parallel sub-resolvers / S2 workers can update safely.
type ExecStats struct {
	KVGets         atomic.Int64
	KVBatchGets    atomic.Int64
	KVBatchGetKeys atomic.Int64
	KVScans        atomic.Int64
	KVKeysScanned  atomic.Int64
	KVBytesRead    atomic.Int64
	KVSets         atomic.Int64
	KVDeletes      atomic.Int64
	KVBytesWritten atomic.Int64
	RowCacheHits   atomic.Int64
}

type execStatsCtxKey struct{}

// NewExecStats creates a fresh per-request ExecStats collector.
func NewExecStats() *ExecStats {
	return &ExecStats{}
}

// WithExecStats attaches an *ExecStats collector to ctx.
func WithExecStats(ctx context.Context, stats *ExecStats) context.Context {
	if stats == nil {
		return ctx
	}
	return context.WithValue(ctx, execStatsCtxKey{}, stats)
}

// ExecStatsFromContext returns the active *ExecStats from ctx, or nil if none.
func ExecStatsFromContext(ctx context.Context) *ExecStats {
	if ctx == nil {
		return nil
	}
	if s, ok := ctx.Value(execStatsCtxKey{}).(*ExecStats); ok {
		return s
	}
	return nil
}

// ToMap converts ExecStats + elapsed duration into a JSON-friendly map for GraphQL extensions.
func (es *ExecStats) ToMap(elapsed time.Duration) map[string]any {
	return map[string]any{
		"durationMs":     float64(elapsed.Microseconds()) / 1000.0,
		"kvGets":         es.KVGets.Load(),
		"kvBatchGets":    es.KVBatchGets.Load(),
		"kvBatchGetKeys": es.KVBatchGetKeys.Load(),
		"kvScans":        es.KVScans.Load(),
		"kvKeysScanned":  es.KVKeysScanned.Load(),
		"kvBytesRead":    es.KVBytesRead.Load(),
		"kvSets":         es.KVSets.Load(),
		"kvDeletes":      es.KVDeletes.Load(),
		"kvBytesWritten": es.KVBytesWritten.Load(),
		"rowCacheHits":   es.RowCacheHits.Load(),
	}
}

// wrapKVTxnWithStats wraps kvTxn to record all KV operations into stats when stats != nil.
func wrapKVTxnWithStats(kvTxn x.KVTxn, stats *ExecStats) x.KVTxn {
	if stats == nil || kvTxn == nil {
		return kvTxn
	}
	if existing, ok := kvTxn.(*statsKVTxn); ok && existing.stats == stats {
		return kvTxn
	}
	return &statsKVTxn{KVTxn: kvTxn, stats: stats}
}

type statsKVTxn struct {
	x.KVTxn
	stats *ExecStats
}

func (t *statsKVTxn) Get(key []byte) (x.KVItem, error) {
	t.stats.KVGets.Add(1)
	item, err := t.KVTxn.Get(key)
	if err == nil && item != nil {
		n := int64(len(key))
		_ = item.Value(func(val []byte) error {
			n += int64(len(val))
			return nil
		})
		t.stats.KVBytesRead.Add(n)
	}
	return item, err
}

func (t *statsKVTxn) BatchGet(keys [][]byte) (map[string][]byte, error) {
	t.stats.KVBatchGets.Add(1)
	t.stats.KVBatchGetKeys.Add(int64(len(keys)))
	res, err := t.KVTxn.BatchGet(keys)
	if err == nil && len(res) > 0 {
		var total int64
		for k, v := range res {
			total += int64(len(k) + len(v))
		}
		t.stats.KVBytesRead.Add(total)
	}
	return res, err
}

func (t *statsKVTxn) Set(key, val []byte) error {
	t.stats.KVSets.Add(1)
	t.stats.KVBytesWritten.Add(int64(len(key) + len(val)))
	return t.KVTxn.Set(key, val)
}

func (t *statsKVTxn) SupportsLazyUnique() bool {
	if lu, ok := t.KVTxn.(x.LazyUniqueKVTxn); ok {
		return lu.SupportsLazyUnique()
	}
	return false
}

func (t *statsKVTxn) SetPresumeNotExists(key, val []byte) error {
	t.stats.KVSets.Add(1)
	t.stats.KVBytesWritten.Add(int64(len(key) + len(val)))
	if lu, ok := t.KVTxn.(x.LazyUniqueKVTxn); ok {
		return lu.SetPresumeNotExists(key, val)
	}
	return t.KVTxn.Set(key, val)
}

func (t *statsKVTxn) SetWithMeta(key, val []byte, meta byte) error {
	t.stats.KVSets.Add(1)
	t.stats.KVBytesWritten.Add(int64(len(key) + len(val)))
	return t.KVTxn.SetWithMeta(key, val, meta)
}

func (t *statsKVTxn) SetWithDiscard(key, val []byte, meta byte) error {
	t.stats.KVSets.Add(1)
	t.stats.KVBytesWritten.Add(int64(len(key) + len(val)))
	return t.KVTxn.SetWithDiscard(key, val, meta)
}

func (t *statsKVTxn) SetEntry(e *badger.Entry) error {
	t.stats.KVSets.Add(1)
	if e != nil {
		t.stats.KVBytesWritten.Add(int64(len(e.Key) + len(e.Value)))
	}
	return t.KVTxn.SetEntry(e)
}

func (t *statsKVTxn) Delete(key []byte) error {
	t.stats.KVDeletes.Add(1)
	t.stats.KVBytesWritten.Add(int64(len(key)))
	return t.KVTxn.Delete(key)
}

func (t *statsKVTxn) NewIterator(opt x.KVIterOpts) x.KVIterator {
	t.stats.KVScans.Add(1)
	it := t.KVTxn.NewIterator(opt)
	if it == nil {
		return nil
	}
	return &statsKVIterator{
		KVIterator: it,
		stats:      t.stats,
		keyOnly:    opt.KeyOnly,
	}
}

type statsKVIterator struct {
	x.KVIterator
	stats   *ExecStats
	keyOnly bool
	counted bool
}

func (it *statsKVIterator) recordCurrent() {
	if it.counted || !it.KVIterator.Valid() {
		return
	}
	it.counted = true
	it.stats.KVKeysScanned.Add(1)
	item := it.KVIterator.Item()
	if item != nil {
		n := int64(len(item.Key()))
		if !it.keyOnly {
			_ = item.Value(func(val []byte) error {
				n += int64(len(val))
				return nil
			})
		}
		it.stats.KVBytesRead.Add(n)
	}
}

func (it *statsKVIterator) Rewind() {
	it.counted = false
	it.KVIterator.Rewind()
	it.recordCurrent()
}

func (it *statsKVIterator) Seek(key []byte) {
	it.counted = false
	it.KVIterator.Seek(key)
	it.recordCurrent()
}

func (it *statsKVIterator) Next() {
	it.counted = false
	it.KVIterator.Next()
	it.recordCurrent()
}
