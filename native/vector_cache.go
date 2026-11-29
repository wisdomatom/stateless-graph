package native

import (
	"sync"
	"time"

	"github.com/dgryski/go-farm"
	"github.com/wisdomatom/stateless-graph/tok/index"
)

const (
	vecCacheShards      = 64
	vecCacheMaxPerShard = 2048 // 64 * 2048 = 131,072 cached HNSW nodes/vectors in RAM
	// DefaultVectorCacheTTL bounds cross-instance staleness in multi-instance deployments
	// with zero extra TiKV RPCs on the hot path (local writes still invalidate immediately).
	DefaultVectorCacheTTL = 5 * time.Second
)

type vecCacheEntry struct {
	val      []byte
	expireAt int64 // unix nanos
}

type vecCacheShard struct {
	mu      sync.RWMutex
	entries map[string]vecCacheEntry
	order   []string
}

// SharedVectorCache is a process-wide, 64-shard striped TTL-bounded in-memory cache wrapping
// FlatViCache so HNSW graph hops hit local RAM (<100ns) instead of TiKV network RPCs.
type SharedVectorCache struct {
	ttl    time.Duration
	shards [vecCacheShards]vecCacheShard
}

var defaultVectorCache = newSharedVectorCache(DefaultVectorCacheTTL)

func newSharedVectorCache(ttl time.Duration) *SharedVectorCache {
	c := &SharedVectorCache{ttl: ttl}
	for i := range c.shards {
		c.shards[i].entries = make(map[string]vecCacheEntry, 64)
	}
	return c
}

// DefaultVectorCache returns the global HNSW shared memory cache singleton.
func DefaultVectorCache() *SharedVectorCache {
	return defaultVectorCache
}

func (c *SharedVectorCache) shardFor(key []byte) *vecCacheShard {
	return &c.shards[farm.Fingerprint64(key)&(vecCacheShards-1)]
}

func (c *SharedVectorCache) get(key []byte) ([]byte, bool) {
	sh := c.shardFor(key)
	now := time.Now().UnixNano()
	sh.mu.RLock()
	ent, ok := sh.entries[string(key)]
	sh.mu.RUnlock()
	if !ok || (ent.expireAt > 0 && now >= ent.expireAt) {
		return nil, false
	}
	return ent.val, true
}

func (c *SharedVectorCache) put(key []byte, val []byte) {
	sh := c.shardFor(key)
	kStr := string(key)
	cp := make([]byte, len(val))
	copy(cp, val)
	var exp int64
	if c.ttl > 0 {
		exp = time.Now().Add(c.ttl).UnixNano()
	}

	sh.mu.Lock()
	if _, exists := sh.entries[kStr]; !exists {
		if len(sh.order) >= vecCacheMaxPerShard {
			evict := sh.order[0]
			sh.order = sh.order[1:]
			delete(sh.entries, evict)
		}
		sh.order = append(sh.order, kStr)
	}
	sh.entries[kStr] = vecCacheEntry{val: cp, expireAt: exp}
	sh.mu.Unlock()
}

// InvalidateAll clears all cached HNSW nodes/vectors (called on vector writes or drops).
func (c *SharedVectorCache) InvalidateAll() {
	for i := range c.shards {
		sh := &c.shards[i]
		sh.mu.Lock()
		if len(sh.entries) > 0 {
			sh.entries = make(map[string]vecCacheEntry, 64)
			sh.order = sh.order[:0]
		}
		sh.mu.Unlock()
	}
}

type cachedLocalCache struct {
	shared *SharedVectorCache
	base   index.LocalCache
}

// Wrap wraps a per-query FlatViCache with the process-wide SharedVectorCache.
func (c *SharedVectorCache) Wrap(base index.LocalCache) index.LocalCache {
	return &cachedLocalCache{shared: c, base: base}
}

func (w *cachedLocalCache) Get(key []byte) ([]byte, error) {
	if val, ok := w.shared.get(key); ok {
		GlobalMetrics.VectorCacheHits.Add(1)
		return val, nil
	}
	GlobalMetrics.VectorCacheMisses.Add(1)
	val, err := w.base.Get(key)
	if err == nil && len(val) > 0 {
		w.shared.put(key, val)
	}
	return val, err
}

func (w *cachedLocalCache) GetWithLockHeld(key []byte) ([]byte, error) {
	return w.Get(key)
}

func (w *cachedLocalCache) Find(prefix []byte, filter func(val []byte) bool) (uint64, error) {
	return w.base.Find(prefix, filter)
}
