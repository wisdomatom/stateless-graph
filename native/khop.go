package native

import (
	"context"
	"strings"
	"sync"

	"github.com/wisdomatom/stateless-graph/storage/flat"
)

// KHopOptions configures native K-Hop neighborhood subgraph expansion on Flat Storage.
type KHopOptions struct {
	StartUIDs  []uint64
	EdgeAttrs  []string
	MaxDepth   int    // Number of hops (default 2, capped at 16)
	Direction  string // "OUT" (default), "IN", or "BOTH"
	MaxNodes   int    // Supernode circuit breaker for visited nodes (default 10000)
	MaxEdges   int    // Supernode circuit breaker for collected edges (default 50000)
	NeedFacets bool
	EdgeFilter func(predicate string, fMap map[string]any) bool
}

// KHopNode represents a node discovered at `Depth` hops from the seed set.
type KHopNode struct {
	UID   uint64
	Depth int
}

// KHopEdge represents a directed edge traversed during K-Hop expansion.
type KHopEdge struct {
	FromUID   uint64
	ToUID     uint64
	Predicate string
	Depth     int
	Facets    map[string]any
}

// KHopResult holds the deduplicated subgraph nodes and edges discovered within K hops.
type KHopResult struct {
	Nodes     []KHopNode
	Edges     []KHopEdge
	Truncated bool
}

// KHopSubgraph expands a bounded K-Hop neighborhood subgraph directly on Flat Storage
// using concurrent batched BFS with KeyOnly fast path when facets are not needed.
func (s *Store) KHopSubgraph(ctx context.Context, ns uint32, opts KHopOptions) (*KHopResult, error) {
	res := &KHopResult{}
	if s == nil || len(opts.StartUIDs) == 0 || len(opts.EdgeAttrs) == 0 {
		return res, nil
	}
	maxDepth := opts.MaxDepth
	if maxDepth <= 0 {
		maxDepth = 2
	}
	if maxDepth > 16 {
		maxDepth = 16
	}
	maxNodes := opts.MaxNodes
	if maxNodes <= 0 {
		maxNodes = 10000
	}
	maxEdges := opts.MaxEdges
	if maxEdges <= 0 {
		maxEdges = 50000
	}
	dir := strings.ToUpper(strings.TrimSpace(opts.Direction))
	if dir != "IN" && dir != "BOTH" {
		dir = "OUT"
	}
	wantOut := dir == "OUT" || dir == "BOTH"
	wantIn := dir == "IN" || dir == "BOTH"
	needFacets := opts.NeedFacets || opts.EdgeFilter != nil

	readTs := s.readTimestamp(ctx)
	attrIDs := make([]uint32, len(opts.EdgeAttrs))
	for i, a := range opts.EdgeAttrs {
		attrIDs[i] = flat.PredicateToAttrID(a)
	}

	visitedDepth := make(map[uint64]int, len(opts.StartUIDs)*4)
	frontier := make([]uint64, 0, len(opts.StartUIDs))
	for _, u := range opts.StartUIDs {
		if u == 0 {
			continue
		}
		if _, seen := visitedDepth[u]; !seen {
			if len(res.Nodes) >= maxNodes {
				res.Truncated = true
				break
			}
			visitedDepth[u] = 0
			frontier = append(frontier, u)
			res.Nodes = append(res.Nodes, KHopNode{UID: u, Depth: 0})
		}
	}

	type edgeKey struct {
		from uint64
		to   uint64
		pred string
	}
	seenEdges := make(map[edgeKey]struct{})

	for depth := 1; depth <= maxDepth && len(frontier) > 0; depth++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}

		workers := len(frontier)
		if workers > spConcurrentWorkers {
			workers = spConcurrentWorkers
		}
		jobs := make(chan uint64, len(frontier))
		for _, u := range frontier {
			jobs <- u
		}
		close(jobs)

		type hopBatch struct {
			edges []KHopEdge
		}
		batches := make([]hopBatch, workers)
		var wg sync.WaitGroup
		var errMu sync.Mutex
		var firstErr error

		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func(wIdx int) {
				defer wg.Done()
				rTxn := s.db.NewTransactionAt(readTs, false)
				defer rTxn.Discard()
				var local []KHopEdge
				for u := range jobs {
					if ctx.Err() != nil {
						return
					}
					shardID := flat.CalculateShardID(u, 0)
					for idx, attrID := range attrIDs {
						pred := opts.EdgeAttrs[idx]
						if wantOut {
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
								ent := it.Entry()
								var fMap map[string]any
								if needFacets {
									fMap = DecodeFacetsBytes(ent.Facets)
									if opts.EdgeFilter != nil && !opts.EdgeFilter(pred, fMap) {
										continue
									}
								}
								local = append(local, KHopEdge{
									FromUID:   u,
									ToUID:     ent.ToUID,
									Predicate: pred,
									Depth:     depth,
									Facets:    fMap,
								})
							}
							it.Close()
						}
						if wantIn {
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
								ent := it.Entry()
								var fMap map[string]any
								if needFacets {
									fMap = DecodeFacetsBytes(ent.Facets)
									if opts.EdgeFilter != nil && !opts.EdgeFilter(pred, fMap) {
										continue
									}
								}
								local = append(local, KHopEdge{
									FromUID:   ent.ToUID, // original FromUID of reverse edge
									ToUID:     u,
									Predicate: pred,
									Depth:     depth,
									Facets:    fMap,
								})
							}
							it.Close()
						}
					}
				}
				batches[wIdx].edges = local
			}(w)
		}
		wg.Wait()
		if firstErr != nil {
			return nil, firstErr
		}

		var nextFrontier []uint64
		for _, b := range batches {
			for _, e := range b.edges {
				// Check node admission BEFORE admitting the edge so truncated responses
				// never contain dangling edges whose endpoints are absent from res.Nodes.
				var newEndpoints []uint64
				for _, cand := range []uint64{e.ToUID, e.FromUID} {
					if _, seen := visitedDepth[cand]; !seen {
						newEndpoints = append(newEndpoints, cand)
					}
				}
				if len(res.Nodes)+len(newEndpoints) > maxNodes {
					res.Truncated = true
					break
				}
				ek := edgeKey{from: e.FromUID, to: e.ToUID, pred: e.Predicate}
				if _, dup := seenEdges[ek]; !dup {
					if len(res.Edges) >= maxEdges {
						res.Truncated = true
						break
					}
					seenEdges[ek] = struct{}{}
					res.Edges = append(res.Edges, e)
				}
				for _, cand := range newEndpoints {
					visitedDepth[cand] = depth
					res.Nodes = append(res.Nodes, KHopNode{UID: cand, Depth: depth})
					nextFrontier = append(nextFrontier, cand)
				}
			}
			if res.Truncated {
				break
			}
		}
		if res.Truncated {
			break
		}
		frontier = nextFrontier
	}
	return res, nil
}
