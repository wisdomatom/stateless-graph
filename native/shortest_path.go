package native

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/wisdomatom/stateless-graph/protos/pb"
	"github.com/wisdomatom/stateless-graph/schema"
	"github.com/wisdomatom/stateless-graph/storage/flat"
	"github.com/wisdomatom/stateless-graph/x"
)

const (
	spConcurrentWorkers    = 16
	DefaultMaxVisitedNodes = 100_000
	DefaultMaxScannedEdges = 500_000
)

// ErrShortestPathBudgetExceeded is returned when a graph traversal hits the
// supernode circuit-breaker budget (MaxVisitedNodes or MaxScannedEdges).
var ErrShortestPathBudgetExceeded = errors.New("native: shortest path budget exceeded (supernode circuit breaker)")

// PathStep represents a single directed edge hop in a shortest path.
type PathStep struct {
	FromUID   uint64
	ToUID     uint64
	Predicate string
	Weight    float64
	Facets    map[string]any
}

// PathResult represents a complete shortest path of UIDs, steps, and total weight.
type PathResult struct {
	UIDs   []uint64
	Steps  []PathStep
	Weight float64
}

// ShortestPathOptions configures native K-Shortest-Path execution.
type ShortestPathOptions struct {
	FromUID     uint64
	ToUID       uint64
	EdgeAttrs   []string
	NumPaths    int
	MinWeight   float64
	MaxWeight   float64
	WeightFacet string
	NeedFacets      bool
	MaxDepth        int
	MaxVisitedNodes int
	MaxScannedEdges int
	EdgeFilter      func(predicate string, fMap map[string]any) bool
}

type pathState struct {
	uid    uint64
	dist   float64
	steps  []PathStep
	inPath map[uint64]bool
}

type pathHeap []*pathState

func (h pathHeap) Len() int           { return len(h) }
func (h pathHeap) Less(i, j int) bool { return h[i].dist < h[j].dist }
func (h pathHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *pathHeap) Push(x any)        { *h = append(*h, x.(*pathState)) }
func (h *pathHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type pathResultHeap []*PathResult

func (h pathResultHeap) Len() int { return len(h) }
func (h pathResultHeap) Less(i, j int) bool {
	if h[i].Weight != h[j].Weight {
		return h[i].Weight < h[j].Weight
	}
	return len(h[i].Steps) < len(h[j].Steps)
}
func (h pathResultHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *pathResultHeap) Push(x any)   { *h = append(*h, x.(*PathResult)) }
func (h *pathResultHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

func extractFacetWeight(fMap map[string]any, weightFacet string) (float64, bool) {
	if weightFacet == "" {
		return 1.0, true
	}
	v, ok := fMap[weightFacet]
	if !ok || v == nil {
		return 0, false
	}
	switch nv := v.(type) {
	case float64:
		return nv, true
	case int64:
		return float64(nv), true
	case int:
		return float64(nv), true
	case string:
		if parsed, err := strconv.ParseFloat(nv, 64); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

type cachedEdge struct {
	toUID     uint64
	predicate string
	facets    map[string]any
	weight    float64
}

type bannedEdgeKey struct {
	fromUID   uint64
	toUID     uint64
	predicate string
}

// KShortestPaths finds up to `opts.NumPaths` simple shortest paths directly on Flat Storage:
//   - Unweighted single-path with reverse indexes: Bidirectional Concurrent BFS (O(2*b^(d/2))).
//   - Unweighted single-path without reverse indexes: Batched Concurrent Forward BFS.
//   - K > 1 simple paths (MinWeight == 0): Yen's K-Shortest Simple Paths algorithm.
//   - General weighted / MinWeight > 0: Dijkstra with adjacency caching.
func (s *Store) KShortestPaths(ctx context.Context, ns uint32, opts ShortestPathOptions) ([]*PathResult, error) {
	if opts.FromUID == 0 || opts.ToUID == 0 || len(opts.EdgeAttrs) == 0 {
		return nil, nil
	}
	if opts.NumPaths <= 0 {
		opts.NumPaths = 1
	}
	if opts.MaxDepth <= 0 {
		opts.MaxDepth = 32
	}
	maxVisited := opts.MaxVisitedNodes
	if maxVisited <= 0 {
		maxVisited = DefaultMaxVisitedNodes
	}
	maxEdges := opts.MaxScannedEdges
	if maxEdges <= 0 {
		maxEdges = DefaultMaxScannedEdges
	}
	if opts.FromUID == opts.ToUID {
		return []*PathResult{{UIDs: []uint64{opts.FromUID}, Weight: 0}}, nil
	}

	var visitedNodes atomic.Int64
	var scannedEdges atomic.Int64
	checkNodeBudget := func(delta int64) error {
		if visitedNodes.Add(delta) > int64(maxVisited) {
			return ErrShortestPathBudgetExceeded
		}
		return nil
	}
	checkEdgeBudget := func(delta int64) error {
		if scannedEdges.Add(delta) > int64(maxEdges) {
			return ErrShortestPathBudgetExceeded
		}
		return nil
	}

	readTs := s.readTimestamp(ctx)
	attrIDs := make([]uint32, len(opts.EdgeAttrs))
	allReversed := true
	for i, a := range opts.EdgeAttrs {
		attrIDs[i] = flat.PredicateToAttrID(a)
		fullAttr := x.NamespaceAttr(uint64(ns), a)
		if su, ok := schema.State().Get(ctx, fullAttr); !ok || su.Directive != pb.SchemaUpdate_REVERSE {
			allReversed = false
		}
	}

	needFacets := opts.NeedFacets || opts.WeightFacet != "" || opts.EdgeFilter != nil

	var adjMu sync.RWMutex
	adjCache := make(map[uint64][]cachedEdge)
	revAdjCache := make(map[uint64][]cachedEdge)

	// batchFetchOut fetches outgoing edges for all uncached UIDs in `uids` concurrently.
	batchFetchOut := func(uids []uint64) error {
		var missing []uint64
		adjMu.RLock()
		for _, u := range uids {
			if _, ok := adjCache[u]; !ok {
				missing = append(missing, u)
			}
		}
		adjMu.RUnlock()
		if len(missing) == 0 {
			return nil
		}

		workers := len(missing)
		if workers > spConcurrentWorkers {
			workers = spConcurrentWorkers
		}
		jobs := make(chan uint64, len(missing))
		for _, u := range missing {
			jobs <- u
		}
		close(jobs)

		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rTxn := s.db.NewTransactionAt(readTs, false)
				defer rTxn.Discard()
				for u := range jobs {
					if ctx.Err() != nil {
						return
					}
					if berr := checkNodeBudget(1); berr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = berr
						}
						errMu.Unlock()
						return
					}
					shardID := flat.CalculateShardID(u, 0)
					var out []cachedEdge
					for idx, attrID := range attrIDs {
						pred := opts.EdgeAttrs[idx]
						var it flat.EdgeIterator
						var err error
						if needFacets {
							it, err = s.engine.ScanOutEdgesFrom(rTxn, shardID, ns, attrID, u, 0)
						} else {
							it, err = s.engine.ScanOutEdgesKeyOnly(rTxn, shardID, ns, attrID, u, 0)
						}
						if err != nil {
							errMu.Lock()
							if firstErr == nil {
								firstErr = err
							}
							errMu.Unlock()
							return
						}
						for it.Next() {
							if berr := checkEdgeBudget(1); berr != nil {
								it.Close()
								errMu.Lock()
								if firstErr == nil {
									firstErr = berr
								}
								errMu.Unlock()
								return
							}
							entry := it.Entry()
							var fMap map[string]any
							wgt := 1.0
							if needFacets {
								fMap = DecodeFacetsBytes(entry.Facets)
								if fMap == nil {
									fMap = map[string]any{}
								}
								if opts.EdgeFilter != nil && !opts.EdgeFilter(pred, fMap) {
									continue
								}
								var ok bool
								wgt, ok = extractFacetWeight(fMap, opts.WeightFacet)
								if !ok || wgt < 0 || math.IsNaN(wgt) {
									continue
								}
							} else {
								fMap = map[string]any{}
							}
							out = append(out, cachedEdge{
								toUID:     entry.ToUID,
								predicate: pred,
								facets:    fMap,
								weight:    wgt,
							})
						}
						it.Close()
					}
					adjMu.Lock()
					adjCache[u] = out
					adjMu.Unlock()
				}
			}()
		}
		wg.Wait()
		return firstErr
	}

	// batchFetchRev fetches incoming (reverse) edges concurrently for Bidirectional BFS.
	batchFetchRev := func(uids []uint64) error {
		var missing []uint64
		adjMu.RLock()
		for _, u := range uids {
			if _, ok := revAdjCache[u]; !ok {
				missing = append(missing, u)
			}
		}
		adjMu.RUnlock()
		if len(missing) == 0 {
			return nil
		}

		workers := len(missing)
		if workers > spConcurrentWorkers {
			workers = spConcurrentWorkers
		}
		jobs := make(chan uint64, len(missing))
		for _, u := range missing {
			jobs <- u
		}
		close(jobs)

		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rTxn := s.db.NewTransactionAt(readTs, false)
				defer rTxn.Discard()
				for u := range jobs {
					if ctx.Err() != nil {
						return
					}
					if berr := checkNodeBudget(1); berr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = berr
						}
						errMu.Unlock()
						return
					}
					shardID := flat.CalculateShardID(u, 0)
					var inEdges []cachedEdge
					for idx, attrID := range attrIDs {
						pred := opts.EdgeAttrs[idx]
						var it flat.EdgeIterator
						var err error
						if needFacets {
							it, err = s.engine.ScanInEdgesFrom(rTxn, shardID, ns, attrID, u, 0)
						} else {
							it, err = s.engine.ScanInEdgesKeyOnly(rTxn, shardID, ns, attrID, u, 0)
						}
						if err != nil {
							errMu.Lock()
							if firstErr == nil {
								firstErr = err
							}
							errMu.Unlock()
							return
						}
						for it.Next() {
							if berr := checkEdgeBudget(1); berr != nil {
								it.Close()
								errMu.Lock()
								if firstErr == nil {
									firstErr = berr
								}
								errMu.Unlock()
								return
							}
							entry := it.Entry()
							var fMap map[string]any
							wgt := 1.0
							if needFacets {
								fMap = DecodeFacetsBytes(entry.Facets)
								if fMap == nil {
									fMap = map[string]any{}
								}
								if opts.EdgeFilter != nil && !opts.EdgeFilter(pred, fMap) {
									continue
								}
								var ok bool
								wgt, ok = extractFacetWeight(fMap, opts.WeightFacet)
								if !ok || wgt < 0 || math.IsNaN(wgt) {
									continue
								}
							} else {
								fMap = map[string]any{}
							}
							inEdges = append(inEdges, cachedEdge{
								toUID:     entry.ToUID, // FromUID of the original forward edge
								predicate: pred,
								facets:    fMap,
								weight:    wgt,
							})
						}
						it.Close()
					}
					adjMu.Lock()
					revAdjCache[u] = inEdges
					adjMu.Unlock()
				}
			}()
		}
		wg.Wait()
		return firstErr
	}

	getNeighbors := func(u uint64) ([]cachedEdge, error) {
		adjMu.RLock()
		edges, ok := adjCache[u]
		adjMu.RUnlock()
		if ok {
			return edges, nil
		}
		if err := batchFetchOut([]uint64{u}); err != nil {
			return nil, err
		}
		adjMu.RLock()
		edges = adjCache[u]
		adjMu.RUnlock()
		return edges, nil
	}

	// Fast Path 1: Unweighted single shortest path -> Bidirectional Concurrent BFS (or Batched Forward BFS).
	if opts.NumPaths == 1 && !needFacets && opts.MinWeight == 0 {
		maxHops := opts.MaxDepth
		if opts.MaxWeight > 0 && int(opts.MaxWeight) < maxHops {
			maxHops = int(opts.MaxWeight)
		}
		if allReversed {
			res, err := runBidirectionalBFS(ctx, opts.FromUID, opts.ToUID, maxHops, batchFetchOut, batchFetchRev, &adjMu, adjCache, revAdjCache)
			if err != nil || res == nil {
				return nil, err
			}
			return []*PathResult{res}, nil
		}
		res, err := runBatchedForwardBFS(ctx, opts.FromUID, opts.ToUID, maxHops, batchFetchOut, &adjMu, adjCache)
		if err != nil || res == nil {
			return nil, err
		}
		return []*PathResult{res}, nil
	}

	// Fast Path 1b: Weighted / Facet-filtered single shortest path with reverse indexes -> Bidirectional Dijkstra!
	if opts.NumPaths == 1 && needFacets && opts.MinWeight == 0 && allReversed {
		res, err := runBidirectionalDijkstra(ctx, opts.FromUID, opts.ToUID, opts.MaxDepth, opts.MaxWeight, batchFetchOut, batchFetchRev, &adjMu, adjCache, revAdjCache)
		if err != nil || res == nil {
			return nil, err
		}
		return []*PathResult{res}, nil
	}

	// singleShortestDijkstra finds 1 optimal simple path from startUID to opts.ToUID avoiding banned nodes/edges.
	singleShortestDijkstra := func(startUID uint64, maxDepth int, maxWeight float64, bannedNodes map[uint64]bool, bannedEdges map[bannedEdgeKey]bool) (*PathResult, error) {
		pq := &pathHeap{
			&pathState{
				uid:    startUID,
				dist:   0,
				inPath: map[uint64]bool{startUID: true},
			},
		}
		heap.Init(pq)
		bestDist := map[uint64]float64{startUID: 0}

		for pq.Len() > 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			cur := heap.Pop(pq).(*pathState)
			if maxWeight > 0 && cur.dist > maxWeight {
				break
			}
			if cur.uid == opts.ToUID {
				uids := make([]uint64, 0, len(cur.steps)+1)
				uids = append(uids, startUID)
				for _, st := range cur.steps {
					uids = append(uids, st.ToUID)
				}
				return &PathResult{UIDs: uids, Steps: cur.steps, Weight: cur.dist}, nil
			}
			if d, ok := bestDist[cur.uid]; ok && cur.dist > d {
				continue
			}
			if len(cur.steps) >= maxDepth {
				continue
			}
			neighbors, err := getNeighbors(cur.uid)
			if err != nil {
				return nil, err
			}
			for _, ne := range neighbors {
				if bannedNodes[ne.toUID] || cur.inPath[ne.toUID] {
					continue
				}
				if bannedEdges[bannedEdgeKey{fromUID: cur.uid, toUID: ne.toUID, predicate: ne.predicate}] {
					continue
				}
				nd := cur.dist + ne.weight
				if maxWeight > 0 && nd > maxWeight {
					continue
				}
				if prev, ok := bestDist[ne.toUID]; ok && nd >= prev {
					continue
				}
				bestDist[ne.toUID] = nd
				nextSteps := make([]PathStep, len(cur.steps)+1)
				copy(nextSteps, cur.steps)
				nextSteps[len(cur.steps)] = PathStep{
					FromUID:   cur.uid,
					ToUID:     ne.toUID,
					Predicate: ne.predicate,
					Weight:    ne.weight,
					Facets:    ne.facets,
				}
				nextInPath := make(map[uint64]bool, len(cur.inPath)+1)
				for k, v := range cur.inPath {
					nextInPath[k] = v
				}
				nextInPath[ne.toUID] = true
				heap.Push(pq, &pathState{
					uid:    ne.toUID,
					dist:   nd,
					steps:  nextSteps,
					inPath: nextInPath,
				})
			}
		}
		return nil, nil
	}

	// Fast Path 2: Yen's K-Shortest Simple Paths algorithm (O(K * N * (M + N log N))).
	if opts.MinWeight == 0 {
		first, err := singleShortestDijkstra(opts.FromUID, opts.MaxDepth, opts.MaxWeight, nil, nil)
		if err != nil || first == nil {
			return nil, err
		}
		results := []*PathResult{first}
		if opts.NumPaths == 1 {
			return results, nil
		}

		candHeap := &pathResultHeap{}
		heap.Init(candHeap)
		seenPathKeys := map[string]struct{}{pathSignature(first): {}}

		for k := 1; k < opts.NumPaths; k++ {
			prevPath := results[k-1]
			for i := 0; i < len(prevPath.Steps); i++ {
				spurNode := prevPath.UIDs[i]
				rootSteps := prevPath.Steps[:i]
				rootUIDs := prevPath.UIDs[:i+1]

				var rootWeight float64
				for _, st := range rootSteps {
					rootWeight += st.Weight
				}

				bannedEdges := make(map[bannedEdgeKey]bool)
				for _, p := range results {
					if len(p.Steps) > i && stepsPrefixEqual(p.Steps, rootSteps) {
						st := p.Steps[i]
						bannedEdges[bannedEdgeKey{fromUID: st.FromUID, toUID: st.ToUID, predicate: st.Predicate}] = true
					}
				}
				bannedNodes := make(map[uint64]bool, i)
				for j := 0; j < i; j++ {
					bannedNodes[rootUIDs[j]] = true
				}

				remDepth := opts.MaxDepth - i
				if remDepth <= 0 {
					continue
				}
				remMaxWeight := 0.0
				if opts.MaxWeight > 0 {
					remMaxWeight = opts.MaxWeight - rootWeight
					if remMaxWeight < 0 {
						continue
					}
				}

				spurPath, serr := singleShortestDijkstra(spurNode, remDepth, remMaxWeight, bannedNodes, bannedEdges)
				if serr != nil {
					return nil, serr
				}
				if spurPath == nil {
					continue
				}

				totalSteps := make([]PathStep, 0, len(rootSteps)+len(spurPath.Steps))
				totalSteps = append(totalSteps, rootSteps...)
				totalSteps = append(totalSteps, spurPath.Steps...)
				totalUIDs := make([]uint64, 0, len(rootUIDs)+len(spurPath.UIDs)-1)
				totalUIDs = append(totalUIDs, rootUIDs...)
				totalUIDs = append(totalUIDs, spurPath.UIDs[1:]...)

				cand := &PathResult{
					UIDs:   totalUIDs,
					Steps:  totalSteps,
					Weight: rootWeight + spurPath.Weight,
				}
				sig := pathSignature(cand)
				if _, dup := seenPathKeys[sig]; !dup {
					seenPathKeys[sig] = struct{}{}
					heap.Push(candHeap, cand)
				}
			}

			if candHeap.Len() == 0 {
				break
			}
			results = append(results, heap.Pop(candHeap).(*PathResult))
		}
		return results, nil
	}

	// Fallback: MinWeight > 0 requires enumerating paths in weight order until MinWeight is met.
	pq := &pathHeap{
		&pathState{
			uid:    opts.FromUID,
			dist:   0,
			inPath: map[uint64]bool{opts.FromUID: true},
		},
	}
	heap.Init(pq)
	visitCount := make(map[uint64]int)
	var results []*PathResult

	for pq.Len() > 0 && len(results) < opts.NumPaths {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		cur := heap.Pop(pq).(*pathState)
		if opts.MaxWeight > 0 && cur.dist > opts.MaxWeight {
			break
		}
		if cur.uid == opts.ToUID {
			if cur.dist < opts.MinWeight {
				continue
			}
			uids := make([]uint64, 0, len(cur.steps)+1)
			uids = append(uids, opts.FromUID)
			for _, st := range cur.steps {
				uids = append(uids, st.ToUID)
			}
			results = append(results, &PathResult{UIDs: uids, Steps: cur.steps, Weight: cur.dist})
			continue
		}
		visitCount[cur.uid]++
		if visitCount[cur.uid] > opts.NumPaths*4 {
			continue
		}
		if len(cur.steps) >= opts.MaxDepth {
			continue
		}
		neighbors, err := getNeighbors(cur.uid)
		if err != nil {
			return nil, err
		}
		for _, ne := range neighbors {
			if cur.inPath[ne.toUID] {
				continue
			}
			nd := cur.dist + ne.weight
			if opts.MaxWeight > 0 && nd > opts.MaxWeight {
				continue
			}
			nextSteps := make([]PathStep, len(cur.steps)+1)
			copy(nextSteps, cur.steps)
			nextSteps[len(cur.steps)] = PathStep{
				FromUID:   cur.uid,
				ToUID:     ne.toUID,
				Predicate: ne.predicate,
				Weight:    ne.weight,
				Facets:    ne.facets,
			}
			nextInPath := make(map[uint64]bool, len(cur.inPath)+1)
			for k, v := range cur.inPath {
				nextInPath[k] = v
			}
			nextInPath[ne.toUID] = true
			heap.Push(pq, &pathState{uid: ne.toUID, dist: nd, steps: nextSteps, inPath: nextInPath})
		}
	}
	return results, nil
}

type biDijkEntry struct {
	uid   uint64
	dist  float64
	depth int
}

type biDijkHeap []biDijkEntry

func (h biDijkHeap) Len() int           { return len(h) }
func (h biDijkHeap) Less(i, j int) bool { return h[i].dist < h[j].dist }
func (h biDijkHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *biDijkHeap) Push(x any)        { *h = append(*h, x.(biDijkEntry)) }
func (h *biDijkHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

type biDijkState struct {
	uid   uint64
	depth int
}

type biDijkPrev struct {
	uid       uint64
	depth     int
	predicate string
	weight    float64
	facets    map[string]any
}

// runBidirectionalDijkstra runs exact hop-constrained weighted Bidirectional Dijkstra over
// (uid, depth) states with Pareto dominance pruning, balanced frontier selection (expanding
// the smaller priority queue), and speculative heap-top parallel prefetching (batching up to
// 32 uncached frontier nodes into concurrent KV scans).
func runBidirectionalDijkstra(
	ctx context.Context,
	fromUID, toUID uint64,
	maxDepth int,
	maxWeight float64,
	batchFetchOut func([]uint64) error,
	batchFetchRev func([]uint64) error,
	adjMu *sync.RWMutex,
	adjCache map[uint64][]cachedEdge,
	revAdjCache map[uint64][]cachedEdge,
) (*PathResult, error) {
	fwdStart := biDijkState{uid: fromUID, depth: 0}
	bwdStart := biDijkState{uid: toUID, depth: 0}
	fwdDist := map[biDijkState]float64{fwdStart: 0}
	bwdDist := map[biDijkState]float64{bwdStart: 0}
	fwdByUID := map[uint64]map[int]float64{fromUID: {0: 0}}
	bwdByUID := map[uint64]map[int]float64{toUID: {0: 0}}
	fwdPrev := map[biDijkState]biDijkPrev{}
	bwdPrev := map[biDijkState]biDijkPrev{}
	fwdSettled := map[biDijkState]bool{}
	bwdSettled := map[biDijkState]bool{}

	fwdPQ := &biDijkHeap{{uid: fromUID, dist: 0, depth: 0}}
	bwdPQ := &biDijkHeap{{uid: toUID, dist: 0, depth: 0}}
	heap.Init(fwdPQ)
	heap.Init(bwdPQ)

	bestDist := math.Inf(1)
	if maxWeight > 0 {
		bestDist = maxWeight + 1e-12
	}
	var bestMeetUID uint64
	var bestMeetFwdDepth int
	var bestMeetBwdDepth int
	found := false

	const prefetchBatchMax = 32
	const prefetchHeapScanMax = 64

	// isDominated returns true if there already exists a state for uid with depth <= d and dist <= nd.
	isDominated := func(byUID map[uint64]map[int]float64, uid uint64, d int, nd float64) bool {
		m, ok := byUID[uid]
		if !ok {
			return false
		}
		for ed, edist := range m {
			if ed <= d && edist <= nd {
				return true
			}
		}
		return false
	}

	recordState := func(byUID map[uint64]map[int]float64, uid uint64, d int, nd float64) {
		m, ok := byUID[uid]
		if !ok {
			m = make(map[int]float64, 2)
			byUID[uid] = m
		}
		m[d] = nd
	}

	fetchWithPrefetch := func(
		uid uint64,
		pq *biDijkHeap,
		settled map[biDijkState]bool,
		distMap map[biDijkState]float64,
		otherMin float64,
		cache map[uint64][]cachedEdge,
		batchFetch func([]uint64) error,
	) ([]cachedEdge, error) {
		adjMu.RLock()
		edges, ok := cache[uid]
		adjMu.RUnlock()
		if ok {
			return edges, nil
		}

		// Collect cur.uid plus up to (prefetchBatchMax-1) promising uncached nodes from top of heap.
		batch := make([]uint64, 1, prefetchBatchMax)
		batch[0] = uid
		seen := map[uint64]struct{}{uid: {}}

		scanLim := len(*pq)
		if scanLim > prefetchHeapScanMax {
			scanLim = prefetchHeapScanMax
		}
		adjMu.RLock()
		for i := 0; i < scanLim && len(batch) < prefetchBatchMax; i++ {
			cand := (*pq)[i]
			st := biDijkState{uid: cand.uid, depth: cand.depth}
			if cand.depth >= maxDepth || settled[st] || cand.dist > distMap[st] {
				continue
			}
			if found && cand.dist+otherMin >= bestDist {
				continue
			}
			if maxWeight > 0 && cand.dist+otherMin > maxWeight {
				continue
			}
			if _, dup := seen[cand.uid]; dup {
				continue
			}
			if _, cached := cache[cand.uid]; cached {
				continue
			}
			seen[cand.uid] = struct{}{}
			batch = append(batch, cand.uid)
		}
		adjMu.RUnlock()

		if err := batchFetch(batch); err != nil {
			// If speculative extra nodes tripped a budget guard, fall back to fetching only cur.uid.
			if len(batch) > 1 {
				adjMu.RLock()
				edges, ok = cache[uid]
				adjMu.RUnlock()
				if ok {
					return edges, nil
				}
				if singleErr := batchFetch([]uint64{uid}); singleErr != nil {
					return nil, singleErr
				}
			} else {
				return nil, err
			}
		}

		adjMu.RLock()
		edges = cache[uid]
		adjMu.RUnlock()
		return edges, nil
	}

	// Prune stale top entries so PQ.Len() and (*PQ)[0].dist stay accurate for balanced selection.
	pruneTop := func(pq *biDijkHeap, settled map[biDijkState]bool, distMap map[biDijkState]float64) {
		for pq.Len() > 0 {
			top := (*pq)[0]
			st := biDijkState{uid: top.uid, depth: top.depth}
			if settled[st] || top.dist > distMap[st] {
				heap.Pop(pq)
				continue
			}
			break
		}
	}

	for {
		pruneTop(fwdPQ, fwdSettled, fwdDist)
		pruneTop(bwdPQ, bwdSettled, bwdDist)
		if fwdPQ.Len() == 0 || bwdPQ.Len() == 0 {
			break
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		fwdMin := (*fwdPQ)[0].dist
		bwdMin := (*bwdPQ)[0].dist
		if found && fwdMin+bwdMin >= bestDist {
			break
		}
		if maxWeight > 0 && fwdMin+bwdMin > maxWeight {
			break
		}

		// Balanced frontier selection: expand the side with fewer active candidates.
		// Exactness is strictly guaranteed by the termination bound fwdMin + bwdMin >= bestDist.
		if fwdPQ.Len() <= bwdPQ.Len() {
			cur := heap.Pop(fwdPQ).(biDijkEntry)
			curSt := biDijkState{uid: cur.uid, depth: cur.depth}
			if fwdSettled[curSt] || cur.dist > fwdDist[curSt] {
				continue
			}
			fwdSettled[curSt] = true
			if cur.depth >= maxDepth {
				continue
			}
			edges, err := fetchWithPrefetch(cur.uid, fwdPQ, fwdSettled, fwdDist, bwdMin, adjCache, batchFetchOut)
			if err != nil {
				return nil, err
			}
			nextDepth := cur.depth + 1
			for _, e := range edges {
				nd := cur.dist + e.weight
				if maxWeight > 0 && nd > maxWeight {
					continue
				}
				if found && nd+bwdMin >= bestDist {
					continue
				}
				if isDominated(fwdByUID, e.toUID, nextDepth, nd) {
					continue
				}
				nextSt := biDijkState{uid: e.toUID, depth: nextDepth}
				if prev, ok := fwdDist[nextSt]; !ok || nd < prev {
					fwdDist[nextSt] = nd
					recordState(fwdByUID, e.toUID, nextDepth, nd)
					fwdPrev[nextSt] = biDijkPrev{uid: cur.uid, depth: cur.depth, predicate: e.predicate, weight: e.weight, facets: e.facets}
					heap.Push(fwdPQ, biDijkEntry{uid: e.toUID, dist: nd, depth: nextDepth})
					if bMap, okB := bwdByUID[e.toUID]; okB {
						for bd, bdist := range bMap {
							if nextDepth+bd <= maxDepth {
								total := nd + bdist
								if (maxWeight <= 0 || total <= maxWeight) && total < bestDist {
									bestDist = total
									bestMeetUID = e.toUID
									bestMeetFwdDepth = nextDepth
									bestMeetBwdDepth = bd
									found = true
								}
							}
						}
					}
				}
			}
		} else {
			cur := heap.Pop(bwdPQ).(biDijkEntry)
			curSt := biDijkState{uid: cur.uid, depth: cur.depth}
			if bwdSettled[curSt] || cur.dist > bwdDist[curSt] {
				continue
			}
			bwdSettled[curSt] = true
			if cur.depth >= maxDepth {
				continue
			}
			edges, err := fetchWithPrefetch(cur.uid, bwdPQ, bwdSettled, bwdDist, fwdMin, revAdjCache, batchFetchRev)
			if err != nil {
				return nil, err
			}
			nextDepth := cur.depth + 1
			for _, e := range edges {
				nd := cur.dist + e.weight
				if maxWeight > 0 && nd > maxWeight {
					continue
				}
				if found && fwdMin+nd >= bestDist {
					continue
				}
				if isDominated(bwdByUID, e.toUID, nextDepth, nd) {
					continue
				}
				nextSt := biDijkState{uid: e.toUID, depth: nextDepth}
				if prev, ok := bwdDist[nextSt]; !ok || nd < prev {
					bwdDist[nextSt] = nd
					recordState(bwdByUID, e.toUID, nextDepth, nd)
					bwdPrev[nextSt] = biDijkPrev{uid: cur.uid, depth: cur.depth, predicate: e.predicate, weight: e.weight, facets: e.facets}
					heap.Push(bwdPQ, biDijkEntry{uid: e.toUID, dist: nd, depth: nextDepth})
					if fMap, okF := fwdByUID[e.toUID]; okF {
						for fd, fdist := range fMap {
							if fd+nextDepth <= maxDepth {
								total := fdist + nd
								if (maxWeight <= 0 || total <= maxWeight) && total < bestDist {
									bestDist = total
									bestMeetUID = e.toUID
									bestMeetFwdDepth = fd
									bestMeetBwdDepth = nextDepth
									found = true
								}
							}
						}
					}
				}
			}
		}
	}

	if !found {
		return nil, nil
	}

	var leftSteps []PathStep
	for cur := (biDijkState{uid: bestMeetUID, depth: bestMeetFwdDepth}); cur != fwdStart; {
		p := fwdPrev[cur]
		leftSteps = append(leftSteps, PathStep{
			FromUID:   p.uid,
			ToUID:     cur.uid,
			Predicate: p.predicate,
			Weight:    p.weight,
			Facets:    p.facets,
		})
		cur = biDijkState{uid: p.uid, depth: p.depth}
	}
	for i, j := 0, len(leftSteps)-1; i < j; i, j = i+1, j-1 {
		leftSteps[i], leftSteps[j] = leftSteps[j], leftSteps[i]
	}

	var rightSteps []PathStep
	for cur := (biDijkState{uid: bestMeetUID, depth: bestMeetBwdDepth}); cur != bwdStart; {
		p := bwdPrev[cur]
		rightSteps = append(rightSteps, PathStep{
			FromUID:   cur.uid,
			ToUID:     p.uid,
			Predicate: p.predicate,
			Weight:    p.weight,
			Facets:    p.facets,
		})
		cur = biDijkState{uid: p.uid, depth: p.depth}
	}

	steps := append(leftSteps, rightSteps...)
	uids := make([]uint64, 0, len(steps)+1)
	uids = append(uids, fromUID)
	for _, st := range steps {
		uids = append(uids, st.ToUID)
	}
	return &PathResult{UIDs: uids, Steps: steps, Weight: bestDist}, nil
}

type bfsParent struct {
	prevUID   uint64
	predicate string
}

func runBidirectionalBFS(
	ctx context.Context,
	fromUID, toUID uint64,
	maxHops int,
	batchFetchOut func([]uint64) error,
	batchFetchRev func([]uint64) error,
	adjMu *sync.RWMutex,
	adjCache, revAdjCache map[uint64][]cachedEdge,
) (*PathResult, error) {
	fwdParent := map[uint64]bfsParent{fromUID: {}}
	bwdParent := map[uint64]bfsParent{toUID: {}}
	fwdFrontier := []uint64{fromUID}
	bwdFrontier := []uint64{toUID}
	fwdDepth := 0
	bwdDepth := 0

	reconstruct := func(meetUID uint64) *PathResult {
		var leftSteps []PathStep
		for cur := meetUID; cur != fromUID; {
			p := fwdParent[cur]
			leftSteps = append(leftSteps, PathStep{
				FromUID:   p.prevUID,
				ToUID:     cur,
				Predicate: p.predicate,
				Weight:    1.0,
				Facets:    map[string]any{},
			})
			cur = p.prevUID
		}
		// Reverse leftSteps
		for i, j := 0, len(leftSteps)-1; i < j; i, j = i+1, j-1 {
			leftSteps[i], leftSteps[j] = leftSteps[j], leftSteps[i]
		}
		var rightSteps []PathStep
		for cur := meetUID; cur != toUID; {
			p := bwdParent[cur]
			rightSteps = append(rightSteps, PathStep{
				FromUID:   cur,
				ToUID:     p.prevUID,
				Predicate: p.predicate,
				Weight:    1.0,
				Facets:    map[string]any{},
			})
			cur = p.prevUID
		}
		steps := append(leftSteps, rightSteps...)
		uids := make([]uint64, 0, len(steps)+1)
		uids = append(uids, fromUID)
		for _, st := range steps {
			uids = append(uids, st.ToUID)
		}
		return &PathResult{UIDs: uids, Steps: steps, Weight: float64(len(steps))}
	}

	for len(fwdFrontier) > 0 && len(bwdFrontier) > 0 && fwdDepth+bwdDepth < maxHops {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(fwdFrontier) <= len(bwdFrontier) {
			if err := batchFetchOut(fwdFrontier); err != nil {
				return nil, err
			}
			var next []uint64
			adjMu.RLock()
			for _, u := range fwdFrontier {
				for _, e := range adjCache[u] {
					if _, seen := fwdParent[e.toUID]; seen {
						continue
					}
					fwdParent[e.toUID] = bfsParent{prevUID: u, predicate: e.predicate}
					if _, hit := bwdParent[e.toUID]; hit {
						adjMu.RUnlock()
						return reconstruct(e.toUID), nil
					}
					next = append(next, e.toUID)
				}
			}
			adjMu.RUnlock()
			fwdFrontier = next
			fwdDepth++
		} else {
			if err := batchFetchRev(bwdFrontier); err != nil {
				return nil, err
			}
			var next []uint64
			adjMu.RLock()
			for _, u := range bwdFrontier {
				for _, e := range revAdjCache[u] {
					if _, seen := bwdParent[e.toUID]; seen {
						continue
					}
					bwdParent[e.toUID] = bfsParent{prevUID: u, predicate: e.predicate}
					if _, hit := fwdParent[e.toUID]; hit {
						adjMu.RUnlock()
						return reconstruct(e.toUID), nil
					}
					next = append(next, e.toUID)
				}
			}
			adjMu.RUnlock()
			bwdFrontier = next
			bwdDepth++
		}
	}
	return nil, nil
}

func runBatchedForwardBFS(
	ctx context.Context,
	fromUID, toUID uint64,
	maxHops int,
	batchFetchOut func([]uint64) error,
	adjMu *sync.RWMutex,
	adjCache map[uint64][]cachedEdge,
) (*PathResult, error) {
	parent := map[uint64]bfsParent{fromUID: {}}
	frontier := []uint64{fromUID}

	for depth := 0; depth < maxHops && len(frontier) > 0; depth++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if err := batchFetchOut(frontier); err != nil {
			return nil, err
		}
		var next []uint64
		adjMu.RLock()
		for _, u := range frontier {
			for _, e := range adjCache[u] {
				if _, seen := parent[e.toUID]; seen {
					continue
				}
				parent[e.toUID] = bfsParent{prevUID: u, predicate: e.predicate}
				if e.toUID == toUID {
					adjMu.RUnlock()
					var steps []PathStep
					for cur := toUID; cur != fromUID; {
						p := parent[cur]
						steps = append(steps, PathStep{
							FromUID:   p.prevUID,
							ToUID:     cur,
							Predicate: p.predicate,
							Weight:    1.0,
							Facets:    map[string]any{},
						})
						cur = p.prevUID
					}
					for i, j := 0, len(steps)-1; i < j; i, j = i+1, j-1 {
						steps[i], steps[j] = steps[j], steps[i]
					}
					uids := make([]uint64, 0, len(steps)+1)
					uids = append(uids, fromUID)
					for _, st := range steps {
						uids = append(uids, st.ToUID)
					}
					return &PathResult{UIDs: uids, Steps: steps, Weight: float64(len(steps))}, nil
				}
				next = append(next, e.toUID)
			}
		}
		adjMu.RUnlock()
		frontier = next
	}
	return nil, nil
}

func stepsPrefixEqual(a, prefix []PathStep) bool {
	if len(a) < len(prefix) {
		return false
	}
	for i := range prefix {
		if a[i].FromUID != prefix[i].FromUID || a[i].ToUID != prefix[i].ToUID || a[i].Predicate != prefix[i].Predicate {
			return false
		}
	}
	return true
}

func pathSignature(p *PathResult) string {
	var b strings.Builder
	for i, st := range p.Steps {
		if i > 0 {
			b.WriteByte('|')
		}
		fmt.Fprintf(&b, "%d:%s->%d", st.FromUID, st.Predicate, st.ToUID)
	}
	return b.String()
}
