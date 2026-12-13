# Stateless Graph

[![Go Version](https://img.shields.io/badge/Go-1.26+-00ADD8?style=flat&logo=go)](https://golang.org)
[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE.txt)

**Stateless Graph** is a cloud-native, **compute-storage decoupled** multi-model graph engine written in Go. It runs seamlessly from **zero-dependency embedded BadgerDB** (single binary) to **horizontally scalable distributed TiKV clusters** with full ACID Percolator transactions.

Designed as the native storage and execution core behind [ZenGraph](https://github.com/wisdomatom/zengraph) (and embeddable directly as a Go library), it eliminates legacy DQL/gRPC/Raft-in-compute overhead and speaks directly to KV storage via packed Row V2 keys, order-preserving composite indexes, HNSW vectors, parallel S2 geo indexes, and graph traversal algorithms.

---

## Key Capabilities

- **Embedded-to-Distributed Dual Backend (`BadgerDB` ↔ `TiKV`)**
  - **Embedded mode**: Zero external dependencies; single-binary local BadgerDB with MVCC transactions (`tiKVAddrs = nil`).
  - **Distributed mode**: Pure stateless compute over TiKV (`Percolator` 1PC / AsyncCommit), scaling reads and writes horizontally without Raft group rebalancing in the compute tier.
- **Packed Row V2 + Active Catalog + Online DDL**
  - Packs all scalar fields of a node into a single `[TypeID || UID]` KV entry with embedded `SchemaVer` barriers, eliminating per-field DataKey amplification and preventing orphan indexes across stale instances.
  - Per-schema Active Catalog with 5s Lease (0 RPC hot path), $O(\Delta)$ incremental diff sync, and non-blocking 3-stage Online DDL backfill (`write_only` → batched backfill → `public`).
- **Order-Preserving Composite Indexes & Covering Scans**
  - Multi-column `@idx` / `@uniIdx` tuple encoding supporting `ASC`/`DESC` order pushdown, KeyOnly counts, and natural Index-Only Covering Scans (0 row fetches).
- **Multi-Model Native Operators**
  - **Graph Traversal**: Bidirectional concurrent BFS, weighted Bidirectional Dijkstra, Yen's K-Shortest Simple Paths, and Supernode circuit breakers.
  - **Vector Search**: 64-shard TTL-bounded `SharedVectorCache` + Hybrid Pre-Filtered HNSW ANN (exact single-`BatchGet` fallback for small filtered candidate sets).
  - **Geo Spatial**: 16-worker parallel S2 covering scan + 16-byte `(lon, lat)` inlined directly in TiKV `Write CF short_value` for zero-fetch exact Haversine nearest-first sorting.
- **Observability & Lightweight CBO Stats**
  - Per-request lock-free `ExecStats` (`kvGets`, `kvBatchGets`, `kvScans`, `kvKeysScanned`, `kvBytesRead/Written`, `rowCacheHits`), Prometheus `/metrics`, and O(hot-table) multi-instance TiKV-shared CBO statistics (safe for 500k+ schemas).

---

## Architecture

```text
               +----------------------------------------------+
               |    Upper API / GraphQL Engine / Go Apps      |
               |         (zengraph / Custom Go App)           |
               +----------------------------------------------+
                                      │ In-Process Go Call (Zero gRPC / Zero DQL)
                                      ▼
      ==================================================================
      |                stateless-graph / native Engine                 |
      |  ┌──────────────────┐ ┌──────────────────┐ ┌────────────────┐ |
      |  | Packed Row V2 &  | | Composite Index  | | Graph / Vector | |
      |  | Snapshot RowCache| | & Online DDL     | | & S2 Geo Algo  | |
      |  └──────────────────┘ └──────────────────┘ └────────────────┘ |
      |  ┌──────────────────┐ ┌──────────────────┐ ┌────────────────┐ |
      |  | Active Catalog   | | O(Hot-Table) CBO | | Per-Request    | |
      |  | (5s Lease + Diff)| | Stats + CAS Lease| | KV ExecStats   | |
      |  └──────────────────┘ └──────────────────┘ └────────────────┘ |
      ==================================================================
                                      │ Unified x.KVDB / storage/flat
                                      ▼
               +----------------------------------------------+
               |     TiKV Cluster (Distributed, Petabyte)     |
               |          or BadgerDB (Embedded Local)        |
               +----------------------------------------------+
```

---

## Benchmarks (Single-Node Local TiKV v8.5.8, Go HTTP Keep-Alive)

Measured end-to-end through `zengraph` → `stateless-graph/native` → local single-node TiKV (`--log-level 3`, 0 errors):

| Workload | Concurrency | Throughput | Latency (P50 / P99) | Notes |
| :--- | :---: | :---: | :---: | :--- |
| **Concurrent Batch Writes** (60k rows) | 256 (batch 40) | **27,373 rows/s** | 345.6ms / 678.0ms | 100% success, 0 errors, 1PC/AsyncCommit |
| **UID PointGet** (`where: { id: { eq } }`) | 128 | **12,935 QPS** | 8.81ms / 25.92ms | Single-snapshot RowCache (1 KV RPC) |
| **`@uni` Filtered Count** (`aggregate`) | 128 | **12,619 QPS** | 9.20ms / 24.99ms | Direct `KeyTypeUnique` single-key `Get` |
| **`@uni` PointGet + Row Fetch** | 128 | **8,608 QPS** | 14.13ms / 29.67ms | `LookupUnique` PointGet + `BatchGet` |
| **Paginated Scan** (`limit: 50`) | 64 | **2,656 QPS** (**132,810 rows/s**) | 22.06ms / 48.57ms | Dynamic `ScanBatchSize` KeyOnly + `BatchGet` |
| **Embedded BadgerDB Full Suite** (30+ suites) | — | **2.04s total** | — | Zero external dependencies |

---

## Quickstart

### Option 1: Start Local TiKV via Docker Compose

```bash
docker compose up -d
# PD endpoint ready at 127.0.0.1:2379
```

*(Alternatively, with TiUP: `tiup playground v8.5.8 --mode tikv-slim --kv 1 --pd 1 --without-monitor`)*

### Option 2: Embed Directly in Go (BadgerDB or TiKV)

```go
package main

import (
	"context"
	"fmt"

	"github.com/wisdomatom/stateless-graph/embeding"
	"github.com/wisdomatom/stateless-graph/native"
)

func main() {
	// Leave TiKVAddrs empty for zero-dependency embedded BadgerDB,
	// or pass []string{"127.0.0.1:2379"} for a distributed TiKV cluster.
	ed, err := embeding.NewEmbedEngine(embeding.StorageConfig{
		EmbedDataDir: "./data",
		TiKVAddrs:    nil, // or []string{"127.0.0.1:2379"}
	})
	if err != nil {
		panic(err)
	}
	defer ed.Close()

	store := native.DefaultStore()
	ctx := context.Background()

	// Write a packed Node Row inside an ACID transaction
	uid, _, _ := native.AllocateUids(1)
	txn := store.BeginWithContext(ctx, 0, true)
	defer txn.Discard()

	bctx := native.NewBatchWriteContext(0)
	_ = txn.SetNodeRow(ctx, bctx, "User", uid, []native.ScalarField{
		{Attr: "User.name", Value: "Alice"},
		{Attr: "User.age", Value: int64(28)},
	})
	if err := txn.Commit(ctx); err != nil {
		panic(err)
	}

	// Read back in a single-TSO snapshot transaction
	rTxn := store.BeginRead(0)
	defer rTxn.Discard()
	rCtx := native.WithTxn(ctx, rTxn)

	rows, _ := store.BatchGetNodeRows(rCtx, 0, []string{"User"}, []uint64{uid}, []string{"User.name", "User.age"})
	fmt.Printf("Loaded node 0x%x: %+v\n", uid, rows[0])
}
```

---

## License

Apache License 2.0. See [LICENSE.txt](LICENSE.txt).
