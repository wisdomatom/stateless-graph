package native

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/stretchr/testify/require"

	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/types"
	"github.com/wisdomatom/stateless-graph/x"
)

func newTempBadgerStore(t *testing.T) *Store {
	t.Helper()
	dir := t.TempDir()
	opts := badger.DefaultOptions(dir).WithLogger(nil)
	db, err := badger.OpenManaged(opts)
	require.NoError(t, err)
	kv := x.NewBadgerKV(db)
	schema.Init(kv)
	t.Cleanup(func() { _ = db.Close() })
	return &Store{
		db:     kv,
		engine: flat.NewEngine(),
	}
}

// TestLocalOCCNoDeadlockIncrementalUniqueKeys reproduces the exact AB-BA multi-key
// incremental unique reservation scenario that deadlocked under striped mutexes,
// and verifies commit-time OCC completes without deadlock and enforces uniqueness.
func TestLocalOCCNoDeadlockIncrementalUniqueKeys(t *testing.T) {
	store := newTempBadgerStore(t)
	ctx := context.Background()
	ns := uint32(0)

	fullAttr := x.NamespaceAttr(uint64(ns), "OccUser.code")
	schema.State().Set(fullAttr, &pb.SchemaUpdate{
		Predicate: fullAttr,
		ValueType: pb.Posting_INT,
		Tokenizer: []string{"int"},
	})

	txnA := store.Begin(ns, true)
	txnB := store.Begin(ns, true)
	defer txnA.Discard()
	defer txnB.Discard()

	bctxA := NewBatchWriteContext(ns)
	bctxB := NewBatchWriteContext(ns)

	// Step 1: Txn A reserves key 101; Txn B reserves key 202.
	dupA1, err := txnA.BatchCheckAndReserveUnique(ctx, bctxA, "OccUser.code", []any{int64(101)}, []uint64{1001})
	require.NoError(t, err)
	require.Equal(t, -1, dupA1)

	dupB1, err := txnB.BatchCheckAndReserveUnique(ctx, bctxB, "OccUser.code", []any{int64(202)}, []uint64{2001})
	require.NoError(t, err)
	require.Equal(t, -1, dupB1)

	// Step 2: Cross-reserve in opposite order concurrently with a strict timeout (must NEVER deadlock).
	done := make(chan struct{})
	var errA, errB error
	go func() {
		defer close(done)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			if _, e := txnA.BatchCheckAndReserveUnique(ctx, bctxA, "OccUser.code", []any{int64(202)}, []uint64{1002}); e != nil {
				errA = e
				return
			}
			errA = txnA.Commit(ctx)
		}()
		go func() {
			defer wg.Done()
			if _, e := txnB.BatchCheckAndReserveUnique(ctx, bctxB, "OccUser.code", []any{int64(101)}, []uint64{2002}); e != nil {
				errB = e
				return
			}
			errB = txnB.Commit(ctx)
		}()
		wg.Wait()
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("deadlock detected during incremental cross-order unique key reservation")
	}

	// Strictly one transaction must commit; the other must fail with ErrKeyAlreadyExists.
	succeeded := 0
	if errA == nil {
		succeeded++
	} else {
		require.True(t, errors.Is(errA, x.ErrKeyAlreadyExists), "unexpected errA: %v", errA)
	}
	if errB == nil {
		succeeded++
	} else {
		require.True(t, errors.Is(errB, x.ErrKeyAlreadyExists), "unexpected errB: %v", errB)
	}
	require.Equal(t, 1, succeeded, "expected strictly 1 winner, got errA=%v errB=%v", errA, errB)
}

// TestLocalOCCCommitHonorsContextCancellation verifies cancelled contexts abort Commit immediately.
func TestLocalOCCCommitHonorsContextCancellation(t *testing.T) {
	store := newTempBadgerStore(t)
	txn := store.Begin(0, true)
	defer txn.Discard()

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := txn.Commit(ctx)
	require.ErrorIs(t, err, context.Canceled)
}

// TestKHopExceedingInitialSeedsTruncates verifies StartUIDs > MaxNodes strictly caps Nodes and sets Truncated.
func TestKHopExceedingInitialSeedsTruncates(t *testing.T) {
	store := newTempBadgerStore(t)
	res, err := store.KHopSubgraph(context.Background(), 0, KHopOptions{
		StartUIDs: []uint64{1, 2, 3, 4, 5, 6},
		EdgeAttrs: []string{"Node.link"},
		MaxDepth:  1,
		MaxNodes:  3,
	})
	require.NoError(t, err)
	require.True(t, res.Truncated, "expected Truncated=true when StartUIDs exceeds MaxNodes")
	require.Len(t, res.Nodes, 3, "expected Nodes capped at MaxNodes")
}

// TestWeightedShortestPathWithMaxDepthConstraint verifies that a lighter-but-deeper path
// to an intermediate node does not prune a heavier-but-shallower path that stays within maxDepth.
func TestWeightedShortestPathWithMaxDepthConstraint(t *testing.T) {
	// Graph:
	//   1 -> 2 (w=1.0)
	//   1 -> 3 (w=0.2) -> 2 (w=0.2)   [total weight to 2 is 0.4 at depth 2, lighter than 1.0 at depth 1!]
	//   2 -> 4 (w=1.0)
	// With maxDepth=2 from 1 to 4:
	//   1 -> 3 -> 2 -> 4 has weight 1.4 but depth 3 (INVALID under maxDepth=2).
	//   1 -> 2 -> 4 has weight 2.0 and depth 2 (OPTIMAL valid path!).
	adjOut := map[uint64][]cachedEdge{
		1: {
			{toUID: 2, predicate: "E", weight: 1.0},
			{toUID: 3, predicate: "E", weight: 0.2},
		},
		3: {
			{toUID: 2, predicate: "E", weight: 0.2},
		},
		2: {
			{toUID: 4, predicate: "E", weight: 1.0},
		},
	}
	adjRev := map[uint64][]cachedEdge{
		2: {
			{toUID: 1, predicate: "E", weight: 1.0},
			{toUID: 3, predicate: "E", weight: 0.2},
		},
		3: {
			{toUID: 1, predicate: "E", weight: 0.2},
		},
		4: {
			{toUID: 2, predicate: "E", weight: 1.0},
		},
	}
	var mu sync.RWMutex
	noopFetch := func([]uint64) error { return nil }

	res, err := runBidirectionalDijkstra(
		context.Background(),
		1, 4,
		2, // maxDepth = 2
		0, // maxWeight unlimited
		noopFetch, noopFetch,
		&mu, adjOut, adjRev,
	)
	require.NoError(t, err)
	require.NotNil(t, res, "must find valid depth-2 path 1 -> 2 -> 4")
	require.Equal(t, []uint64{1, 2, 4}, res.UIDs)
	require.InDelta(t, 2.0, res.Weight, 1e-9)

	// With maxDepth=3, the lighter 3-hop path 1 -> 3 -> 2 -> 4 (weight 1.4) should be chosen.
	res3, err := runBidirectionalDijkstra(
		context.Background(),
		1, 4,
		3,
		0,
		noopFetch, noopFetch,
		&mu, adjOut, adjRev,
	)
	require.NoError(t, err)
	require.NotNil(t, res3)
	require.Equal(t, []uint64{1, 3, 2, 4}, res3.UIDs)
	require.InDelta(t, 1.4, res3.Weight, 1e-9)

	// Sanity check unused import silence if types not needed.
	_ = types.IntID
	_ = math.NaN
}

// TestLocalOCCEdgeFacetsConcurrentUpdateNoLostUpdateOrDirtyIndex reproduces concurrent
// read-modify-write facet updates on the same indexed edge and verifies OCC rejects the
// stale writer, preventing both lost facet updates and orphaned/dirty facet index entries.
func TestLocalOCCEdgeFacetsConcurrentUpdateNoLostUpdateOrDirtyIndex(t *testing.T) {
	store := newTempBadgerStore(t)
	ctx := context.Background()
	ns := uint32(0)

	edgeAttr := "Road.connect"
	fullAttr := x.NamespaceAttr(uint64(ns), edgeAttr)
	schema.State().Set(fullAttr, &pb.SchemaUpdate{
		Predicate: fullAttr,
		ValueType: pb.Posting_UID,
		Directive: pb.SchemaUpdate_REVERSE,
	})
	indexedFacets := []string{"distKm"}

	// Seed edge 1 -> 2 with {distKm: 1, other: 1}.
	seedTxn := store.Begin(ns, true)
	require.NoError(t, seedTxn.SetEdgeWithFacets(ctx, NewBatchWriteContext(ns), 1, 2, edgeAttr, map[string]any{
		"distKm": int64(1),
		"other":  int64(1),
	}, indexedFacets))
	require.NoError(t, seedTxn.Commit(ctx))

	// Two overlapping transactions read-modify-write different facets on the same edge.
	txnA := store.Begin(ns, true)
	txnB := store.Begin(ns, true)
	defer txnA.Discard()
	defer txnB.Discard()

	_, foundA, err := txnA.UpdateEdgeFacets(ctx, NewBatchWriteContext(ns), 1, 2, edgeAttr, map[string]any{"distKm": int64(2)}, indexedFacets)
	require.NoError(t, err)
	require.True(t, foundA)

	_, foundB, err := txnB.UpdateEdgeFacets(ctx, NewBatchWriteContext(ns), 1, 2, edgeAttr, map[string]any{"other": int64(2)}, indexedFacets)
	require.NoError(t, err)
	require.True(t, foundB)

	// A commits first and succeeds; B MUST fail with ErrTxnConflict.
	require.NoError(t, txnA.Commit(ctx))
	errB := txnB.Commit(ctx)
	require.ErrorIs(t, errB, ErrTxnConflict)

	// Verify final edge facets == {distKm: 2, other: 1} and facet index is 100% consistent.
	checkTxn := store.Begin(ns, false)
	defer checkTxn.Discard()
	gotFacets, ok, err := checkTxn.readExistingEdgeFacets(flat.CalculateShardID(1, 0), flat.PredicateToAttrID(edgeAttr), 1, 2)
	require.NoError(t, err)
	require.True(t, ok)
	require.EqualValues(t, 2, gotFacets["distKm"])
	require.EqualValues(t, 1, gotFacets["other"])

	hits1, err := store.LookupFacetIndex(ctx, ns, edgeAttr, "distKm", "eq", int64(1), nil)
	require.NoError(t, err)
	require.Empty(t, hits1, "stale distKm=1 facet index entry must not exist")

	hits2, err := store.LookupFacetIndex(ctx, ns, edgeAttr, "distKm", "eq", int64(2), nil)
	require.NoError(t, err)
	require.Equal(t, []uint64{1}, hits2)
}

// TestLocalOCCListFieldConcurrentMutationConflict verifies overlapping UpdateListField
// calls on the same (uid, attr) are caught by commit-time OCC.
func TestLocalOCCListFieldConcurrentMutationConflict(t *testing.T) {
	store := newTempBadgerStore(t)
	ctx := context.Background()
	ns := uint32(0)

	attr := "TagDoc.tags"
	fullAttr := x.NamespaceAttr(uint64(ns), attr)
	schema.State().Set(fullAttr, &pb.SchemaUpdate{
		Predicate: fullAttr,
		ValueType: pb.Posting_STRING,
		List:      true,
		Tokenizer: []string{"exact"},
	})

	txnA := store.Begin(ns, true)
	txnB := store.Begin(ns, true)
	defer txnA.Discard()
	defer txnB.Discard()

	require.NoError(t, txnA.UpdateListField(ctx, NewBatchWriteContext(ns), 42, attr, true, []any{"go", "graph"}, nil, nil))
	require.NoError(t, txnB.UpdateListField(ctx, NewBatchWriteContext(ns), 42, attr, false, nil, []any{"badger"}, nil))

	require.NoError(t, txnA.Commit(ctx))
	require.ErrorIs(t, txnB.Commit(ctx), ErrTxnConflict)
}

// TestLocalOCCNodeDeleteVsConcurrentEdgeAddNoOrphanEdge verifies that concurrent
// DeleteNodeRow and SetEdgeWithFacets conflict in BOTH commit orders and for BOTH
// source-node and target-node deletion, preventing orphan edges.
func TestLocalOCCNodeDeleteVsConcurrentEdgeAddNoOrphanEdge(t *testing.T) {
	cases := []struct {
		name            string
		deleteTarget    bool
		edgeCommitsFirst bool
	}{
		{"DeleteSource_EdgeFirst", false, true},
		{"DeleteSource_DeleteFirst", false, false},
		{"DeleteTarget_EdgeFirst", true, true},
		{"DeleteTarget_DeleteFirst", true, false},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newTempBadgerStore(t)
			ctx := context.Background()
			ns := uint32(0)

			typeName := "OrphanNode"
			nameAttr := "OrphanNode.name"
			edgeAttr := "OrphanNode.links"
			schema.State().Set(x.NamespaceAttr(uint64(ns), nameAttr), &pb.SchemaUpdate{
				Predicate: x.NamespaceAttr(uint64(ns), nameAttr),
				ValueType: pb.Posting_STRING,
			})
			schema.State().Set(x.NamespaceAttr(uint64(ns), edgeAttr), &pb.SchemaUpdate{
				Predicate: x.NamespaceAttr(uint64(ns), edgeAttr),
				ValueType: pb.Posting_UID,
				Directive: pb.SchemaUpdate_REVERSE,
			})

			// Seed nodes A (uid=10) and B (uid=20).
			seed := store.Begin(ns, true)
			bctx := NewBatchWriteContext(ns)
			require.NoError(t, seed.SetNodeRow(ctx, bctx, typeName, 10, []ScalarField{{Attr: nameAttr, Value: "A"}}))
			require.NoError(t, seed.SetNodeRow(ctx, bctx, typeName, 20, []ScalarField{{Attr: nameAttr, Value: "B"}}))
			require.NoError(t, seed.Commit(ctx))

			delUID := uint64(10)
			if tc.deleteTarget {
				delUID = 20
			}

			txnD := store.Begin(ns, true)
			txnE := store.Begin(ns, true)
			defer txnD.Discard()
			defer txnE.Discard()

			require.NoError(t, txnD.DeleteNodeRow(ctx, NewBatchWriteContext(ns), typeName, delUID, []string{nameAttr}, []string{edgeAttr}))
			require.NoError(t, txnE.SetEdgeWithFacets(ctx, NewBatchWriteContext(ns), 10, 20, edgeAttr, map[string]any{"w": int64(1)}, []string{"w"}))

			if tc.edgeCommitsFirst {
				require.NoError(t, txnE.Commit(ctx))
				require.ErrorIs(t, txnD.Commit(ctx), ErrTxnConflict)
			} else {
				require.NoError(t, txnD.Commit(ctx))
				require.ErrorIs(t, txnE.Commit(ctx), ErrTxnConflict)
			}
		})
	}
}

// TestLocalOCCConcurrentDistinctEdgesSameHubNoFalseConflict verifies that two concurrent
// transactions adding distinct edges (A->B and A->C) on the same hub node A both succeed
// with zero false conflict under the 2-token OCC design.
func TestLocalOCCConcurrentDistinctEdgesSameHubNoFalseConflict(t *testing.T) {
	store := newTempBadgerStore(t)
	ctx := context.Background()
	ns := uint32(0)

	edgeAttr := "Hub.links"
	schema.State().Set(x.NamespaceAttr(uint64(ns), edgeAttr), &pb.SchemaUpdate{
		Predicate: x.NamespaceAttr(uint64(ns), edgeAttr),
		ValueType: pb.Posting_UID,
		Directive: pb.SchemaUpdate_REVERSE,
	})

	txn1 := store.Begin(ns, true)
	txn2 := store.Begin(ns, true)
	defer txn1.Discard()
	defer txn2.Discard()

	require.NoError(t, txn1.SetEdgeWithFacets(ctx, NewBatchWriteContext(ns), 100, 201, edgeAttr, nil, nil))
	require.NoError(t, txn2.SetEdgeWithFacets(ctx, NewBatchWriteContext(ns), 100, 202, edgeAttr, nil, nil))

	require.NoError(t, txn1.Commit(ctx))
	require.NoError(t, txn2.Commit(ctx))
}
