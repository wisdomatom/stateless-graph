package hnsw

import (
	"context"
	"encoding/binary"
	"errors"
	"math"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/wisdomatom/stateless-graph/tok/index"
	opt "github.com/wisdomatom/stateless-graph/tok/options"
)

type simpleMemTxn struct {
	data map[string][]byte
}

func newSimpleMemTxn() *simpleMemTxn {
	return &simpleMemTxn{data: make(map[string][]byte)}
}

func (m *simpleMemTxn) StartTs() uint64 { return 1 }
func (m *simpleMemTxn) Get(key []byte) ([]byte, error) {
	if v, ok := m.data[string(key)]; ok {
		return v, nil
	}
	return nil, errors.New("not found")
}
func (m *simpleMemTxn) GetWithLockHeld(key []byte) ([]byte, error) { return m.Get(key) }
func (m *simpleMemTxn) Find(prefix []byte, filter func([]byte) bool) (uint64, error) {
	return 0, nil
}
func (m *simpleMemTxn) AddMutation(_ context.Context, key []byte, kv *index.KeyValue) error {
	m.data[string(key)] = kv.Value
	return nil
}
func (m *simpleMemTxn) AddMutationWithLockHeld(ctx context.Context, key []byte, kv *index.KeyValue) error {
	return m.AddMutation(ctx, key, kv)
}
func (m *simpleMemTxn) LockKey([]byte)   {}
func (m *simpleMemTxn) UnlockKey([]byte) {}

func float32SliceToBytes(v []float32) []byte {
	b := make([]byte, len(v)*4)
	for i, f := range v {
		binary.LittleEndian.PutUint32(b[i*4:], math.Float32bits(f))
	}
	return b
}

// TestHNSWBridgeTraversalAcrossDeletedHub verifies that when an intermediate hub node B
// in a path A -> B -> C has its vector deleted while its __vector adjacency list remains,
// searchPersistentLayer:
//  1. NEVER returns the deleted node B;
//  2. Bridges across B's adjacency list to recall the live downstream target C.
func TestHNSWBridgeTraversalAcrossDeletedHub(t *testing.T) {
	ctx := context.Background()
	f := CreateFactory[float32](32)
	o := opt.NewOptions()
	o.SetOpt(MaxLevelsOpt, 1)
	o.SetOpt(EfConstructionOpt, 16)
	o.SetOpt(EfSearchOpt, 16)
	o.SetOpt(MaxNeighborsOpt, 16)
	o.SetOpt(MetricOpt, GetSimType[float32](Cosine, 32))

	idx, err := f.Create("0-bridge_vec", o, 32)
	require.NoError(t, err)
	ph := idx.(*persistentHNSW[float32])

	mt := newSimpleMemTxn()
	tc := NewTxnCache(mt, 0)

	// Manually construct a 3-node chain: A(uid=10) -> B(uid=20) -> C(uid=30)
	// Query is identical to C([0, 1]); A is orthogonal([1, 0]); B is the sole bridge.
	vecA := []float32{1, 0}
	vecC := []float32{0, 1}

	// Store vectors for A and C ONLY (B's vector is deleted!)
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.pred, 10), &index.KeyValue{
		Entity: 10, Attr: ph.pred, Value: float32SliceToBytes(vecA),
	}))
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.pred, 30), &index.KeyValue{
		Entity: 30, Attr: ph.pred, Value: float32SliceToBytes(vecC),
	}))

	// Entry = A(10)
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.vecEntryKey, 1), &index.KeyValue{
		Entity: 1, Attr: ph.vecEntryKey, Value: Uint64ToBytes(10),
	}))

	// Adjacency lists: A -> [B(20)], B -> [A(10), C(30)], C -> [B(20)]
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.vecKey, 10), &index.KeyValue{
		Entity: 10, Attr: ph.vecKey, Value: encodeUint64MatrixUnsafe([][]uint64{{20}}),
	}))
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.vecKey, 20), &index.KeyValue{
		Entity: 20, Attr: ph.vecKey, Value: encodeUint64MatrixUnsafe([][]uint64{{10, 30}}),
	}))
	require.NoError(t, mt.AddMutation(ctx, DataKey(ph.vecKey, 30), &index.KeyValue{
		Entity: 30, Attr: ph.vecKey, Value: encodeUint64MatrixUnsafe([][]uint64{{20}}),
	}))

	// Search for C([0, 1]): must bridge across deleted B(20) and recall C(30) as top-1, never returning B(20)
	res, err := ph.Search(ctx, tc, []float32{0, 1}, 2, index.AcceptAll[float32])
	require.NoError(t, err)
	require.NotEmpty(t, res)
	require.Equal(t, uint64(30), res[0], "must bridge across deleted hub B(20) to recall live target C(30)")
	for _, uid := range res {
		require.NotEqual(t, uint64(20), uid, "deleted node B(20) must NEVER be returned")
	}
}
