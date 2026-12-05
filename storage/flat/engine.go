package flat

import (
	"bytes"
	"context"
	"encoding/binary"

	"github.com/wisdomatom/stateless-graph/x"
)

// EdgeEntry 代表一条图边记录
type EdgeEntry struct {
	FromUID uint64
	ToUID   uint64
	Facets  []byte
}

// EdgeIterator 用于流式遍历边的迭代器
type EdgeIterator interface {
	Next() bool
	Entry() EdgeEntry
	Close()
	Error() error
}

type edgeIterator struct {
	it      x.KVIterator
	prefix  []byte
	keyOnly bool
	cur     EdgeEntry
	err     error
	valid   bool
}

func (ei *edgeIterator) Next() bool {
	if !ei.it.Valid() {
		ei.valid = false
		return false
	}

	item := ei.it.Item()
	key := item.Key()
	if !bytes.HasPrefix(key, ei.prefix) {
		ei.valid = false
		return false
	}

	pk, err := DecodeKey(key)
	if err != nil {
		ei.err = err
		ei.valid = false
		return false
	}

	var val []byte
	if !ei.keyOnly {
		val, err = item.ValueCopy(nil)
		if err != nil {
			ei.err = err
			ei.valid = false
			return false
		}
	}

	ei.cur = EdgeEntry{
		FromUID: pk.Uid1,
		ToUID:   pk.Uid2,
		Facets:  val,
	}
	ei.valid = true

	ei.it.Next()
	return true
}

func (ei *edgeIterator) Entry() EdgeEntry {
	return ei.cur
}

func (ei *edgeIterator) Close() {
	ei.it.Close()
}

func (ei *edgeIterator) Error() error {
	return ei.err
}

// Engine 扁平图存储引擎接口
type Engine interface {
	// 标量属性操作
	SetData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, valType byte, data []byte) error
	GetData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) (byte, []byte, error)
	DeleteData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) error
	AddListData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, itemHash uint64, valType byte, data []byte) error
	DeleteListData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, itemHash uint64) error
	DeleteAllData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) error
	ScanData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) ([]byte, [][]byte, error)

	// 关系出边操作
	AddEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, toUID uint64, facets []byte) error
	DeleteEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, toUID uint64) error
	ScanOutEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID uint64) (EdgeIterator, error)
	ScanOutEdgesFrom(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, afterUID uint64) (EdgeIterator, error)
	ScanOutEdgesKeyOnly(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, afterUID uint64) (EdgeIterator, error)

	// 反向入边操作
	AddReverseEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, fromUID uint64, facets []byte) error
	DeleteReverseEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, fromUID uint64) error
	ScanInEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID uint64) (EdgeIterator, error)
	ScanInEdgesFrom(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, afterUID uint64) (EdgeIterator, error)
	ScanInEdgesKeyOnly(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, afterUID uint64) (EdgeIterator, error)

	// 二级索引操作
	AddIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64) error
	AddIndexWithValue(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64, val []byte) error
	DeleteIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64) error
	ScanIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte) ([]uint64, error)
	ScanIndexWithOptions(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, afterUID uint64, limit int) ([]uint64, error)
	ScanIndexWithContext(ctx context.Context, txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, afterUID uint64, limit int) ([]uint64, error)
	ScanIndexWithValues(ctx context.Context, txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte) ([]uint64, [][]byte, error)
	ScanIndexExtremum(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, tokID byte, isMax bool) ([]byte, uint64, bool, error)
}

// DefaultEngine 默认扁平引擎实现
type DefaultEngine struct{}

func NewEngine() Engine {
	return &DefaultEngine{}
}

func (e *DefaultEngine) SetData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, valType byte, data []byte) error {
	k := EncodeDataKey(shardID, ns, attrID, uid)
	val := make([]byte, 1+len(data))
	val[0] = valType
	copy(val[1:], data)
	return txn.Set(k, val)
}

func (e *DefaultEngine) GetData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) (byte, []byte, error) {
	k := EncodeDataKey(shardID, ns, attrID, uid)
	item, err := txn.Get(k)
	if err != nil {
		return 0, nil, err
	}
	val, err := item.ValueCopy(nil)
	if err != nil {
		return 0, nil, err
	}
	if len(val) == 0 {
		return 0, nil, nil
	}
	return val[0], val[1:], nil
}

func (e *DefaultEngine) DeleteData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) error {
	k := EncodeDataKey(shardID, ns, attrID, uid)
	return txn.Delete(k)
}

func (e *DefaultEngine) AddListData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, itemHash uint64, valType byte, data []byte) error {
	k := EncodeListDataKey(shardID, ns, attrID, uid, itemHash)
	val := make([]byte, 1+len(data))
	val[0] = valType
	copy(val[1:], data)
	return txn.Set(k, val)
}

func (e *DefaultEngine) DeleteListData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64, itemHash uint64) error {
	k := EncodeListDataKey(shardID, ns, attrID, uid, itemHash)
	return txn.Delete(k)
}

func (e *DefaultEngine) DeleteAllData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) error {
	prefix := EncodeDataKey(shardID, ns, attrID, uid)
	it := txn.NewIterator(x.KVIterOpts{Prefix: prefix, KeyOnly: true})
	defer it.Close()
	var keysToDelete [][]byte
	for it.Seek(prefix); it.Valid(); it.Next() {
		key := it.Item().Key()
		if !bytes.HasPrefix(key, prefix) {
			break
		}
		keysToDelete = append(keysToDelete, it.Item().KeyCopy(nil))
	}
	for _, k := range keysToDelete {
		if err := txn.Delete(k); err != nil {
			return err
		}
	}
	return nil
}

func (e *DefaultEngine) ScanData(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, uid uint64) ([]byte, [][]byte, error) {
	prefix := EncodeDataKey(shardID, ns, attrID, uid)
	it := txn.NewIterator(x.KVIterOpts{Prefix: prefix, PrefetchValues: true, PrefetchSize: 10})
	defer it.Close()
	var valTypes []byte
	var valBytesList [][]byte
	for it.Seek(prefix); it.Valid(); it.Next() {
		item := it.Item()
		key := item.Key()
		if !bytes.HasPrefix(key, prefix) {
			break
		}
		val, err := item.ValueCopy(nil)
		if err != nil || len(val) == 0 {
			continue
		}
		valTypes = append(valTypes, val[0])
		valBytesList = append(valBytesList, val[1:])
	}
	return valTypes, valBytesList, nil
}

func (e *DefaultEngine) AddEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, toUID uint64, facets []byte) error {
	k := EncodeEdgeKey(shardID, ns, attrID, fromUID, toUID)
	return txn.Set(k, facets)
}

func (e *DefaultEngine) DeleteEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, toUID uint64) error {
	k := EncodeEdgeKey(shardID, ns, attrID, fromUID, toUID)
	return txn.Delete(k)
}

func (e *DefaultEngine) ScanOutEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID uint64) (EdgeIterator, error) {
	return e.ScanOutEdgesFrom(txn, shardID, ns, attrID, fromUID, 0)
}

func (e *DefaultEngine) ScanOutEdgesFrom(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, afterUID uint64) (EdgeIterator, error) {
	return e.scanOutEdges(txn, shardID, ns, attrID, fromUID, afterUID, false)
}

func (e *DefaultEngine) ScanOutEdgesKeyOnly(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, afterUID uint64) (EdgeIterator, error) {
	return e.scanOutEdges(txn, shardID, ns, attrID, fromUID, afterUID, true)
}

func (e *DefaultEngine) scanOutEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, fromUID, afterUID uint64, keyOnly bool) (EdgeIterator, error) {
	prefix := EdgePrefix(shardID, ns, attrID, fromUID)
	opt := x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: !keyOnly,
		PrefetchSize:   100,
		KeyOnly:        keyOnly,
	}

	it := txn.NewIterator(opt)
	if afterUID > 0 {
		seekKey := EncodeEdgeKey(shardID, ns, attrID, fromUID, afterUID+1)
		it.Seek(seekKey)
	} else {
		it.Seek(prefix)
	}

	return &edgeIterator{
		it:      it,
		prefix:  prefix,
		keyOnly: keyOnly,
	}, nil
}

func (e *DefaultEngine) AddReverseEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, fromUID uint64, facets []byte) error {
	k := EncodeReverseKey(shardID, ns, attrID, toUID, fromUID)
	return txn.Set(k, facets)
}

func (e *DefaultEngine) DeleteReverseEdge(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, fromUID uint64) error {
	k := EncodeReverseKey(shardID, ns, attrID, toUID, fromUID)
	return txn.Delete(k)
}

func (e *DefaultEngine) ScanInEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID uint64) (EdgeIterator, error) {
	return e.ScanInEdgesFrom(txn, shardID, ns, attrID, toUID, 0)
}

func (e *DefaultEngine) ScanInEdgesFrom(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, afterUID uint64) (EdgeIterator, error) {
	return e.scanInEdges(txn, shardID, ns, attrID, toUID, afterUID, false)
}

func (e *DefaultEngine) ScanInEdgesKeyOnly(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, afterUID uint64) (EdgeIterator, error) {
	return e.scanInEdges(txn, shardID, ns, attrID, toUID, afterUID, true)
}

func (e *DefaultEngine) scanInEdges(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, toUID, afterUID uint64, keyOnly bool) (EdgeIterator, error) {
	prefix := ReversePrefix(shardID, ns, attrID, toUID)
	opt := x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: !keyOnly,
		PrefetchSize:   100,
		KeyOnly:        keyOnly,
	}

	it := txn.NewIterator(opt)
	if afterUID > 0 {
		seekKey := EncodeReverseKey(shardID, ns, attrID, toUID, afterUID+1)
		it.Seek(seekKey)
	} else {
		it.Seek(prefix)
	}

	return &edgeIterator{
		it:      it,
		prefix:  prefix,
		keyOnly: keyOnly,
	}, nil
}

func (e *DefaultEngine) AddIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64) error {
	k := EncodeIndexKey(shardID, ns, attrID, token, uid)
	return txn.Set(k, nil)
}

func (e *DefaultEngine) AddIndexWithValue(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64, val []byte) error {
	k := EncodeIndexKey(shardID, ns, attrID, token, uid)
	return txn.Set(k, val)
}

func (e *DefaultEngine) ScanIndexWithValues(ctx context.Context, txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte) ([]uint64, [][]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	prefix := IndexPrefix(shardID, ns, attrID, token)
	opt := x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: true,
		PrefetchSize:   1024,
		KeyOnly:        false,
	}
	it := txn.NewIterator(opt)
	defer it.Close()

	var uids []uint64
	var vals [][]byte
	steps := 0
	for it.Seek(prefix); it.Valid(); it.Next() {
		steps++
		if steps&127 == 0 && ctx.Err() != nil {
			return nil, nil, ctx.Err()
		}
		k := it.Item().Key()
		if !bytes.HasPrefix(k, prefix) || len(k) < len(prefix)+8 {
			break
		}
		uid := binary.BigEndian.Uint64(k[len(k)-8:])
		var vCopy []byte
		if raw, err := it.Item().ValueCopy(nil); err == nil && len(raw) > 0 {
			vCopy = raw
		}
		uids = append(uids, uid)
		vals = append(vals, vCopy)
	}
	return uids, vals, nil
}

func (e *DefaultEngine) DeleteIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, uid uint64) error {
	k := EncodeIndexKey(shardID, ns, attrID, token, uid)
	return txn.Delete(k)
}

func (e *DefaultEngine) ScanIndex(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte) ([]uint64, error) {
	return e.ScanIndexWithOptions(txn, shardID, ns, attrID, token, 0, 0)
}

func (e *DefaultEngine) ScanIndexWithOptions(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, afterUID uint64, limit int) ([]uint64, error) {
	return e.ScanIndexWithContext(context.Background(), txn, shardID, ns, attrID, token, afterUID, limit)
}

func (e *DefaultEngine) ScanIndexWithContext(ctx context.Context, txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, token []byte, afterUID uint64, limit int) ([]uint64, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	prefix := IndexPrefix(shardID, ns, attrID, token)
	prefetchSize := 5000
	if limit > 0 && limit < prefetchSize {
		prefetchSize = limit
	}
	opt := x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false, // 索引只需读 Key 中的末尾 8 字节 UID，无需拉取 Value
		PrefetchSize:   prefetchSize,
		KeyOnly:        true,
	}

	it := txn.NewIterator(opt)
	defer it.Close()

	seekKey := prefix
	if afterUID > 0 {
		seekKey = EncodeIndexKey(shardID, ns, attrID, token, afterUID+1)
	}

	capacity := limit
	if capacity <= 0 || capacity > 1024 {
		capacity = 1024
	}
	uids := make([]uint64, 0, capacity)

	steps := 0
	for it.Seek(seekKey); it.Valid(); it.Next() {
		steps++
		if steps&127 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		key := it.Item().Key()
		if !bytes.HasPrefix(key, prefix) {
			break
		}
		if len(key) < 8 {
			continue
		}
		uid := binary.BigEndian.Uint64(key[len(key)-8:])
		if afterUID > 0 && uid <= afterUID {
			continue
		}
		uids = append(uids, uid)
		if limit > 0 && len(uids) >= limit {
			break
		}
	}
	return uids, nil
}

// ScanIndexExtremum 快速获取属性索引的极值（最小值或最大值），耗时为 O(1) 的单次 Seek
// tokID 为索引 tokenizer 的唯一标识字节（如 IdentExact、IdentInt 等）；若为 0 则使用裸属性前缀
// isMax 为 false 时 Seek 索引最前端获取最小值，为 true 时反向 Seek 获取最大值
func (e *DefaultEngine) ScanIndexExtremum(txn x.KVTxn, shardID uint16, ns uint32, attrID uint32, tokID byte, isMax bool) ([]byte, uint64, bool, error) {
	prefix := AttrIndexPrefix(shardID, ns, attrID)
	if tokID != 0 {
		prefix = append(prefix, tokID)
	}
	opt := x.KVIterOpts{
		Prefix:         prefix,
		PrefetchValues: false,
		PrefetchSize:   1,
		IsReverse:      isMax,
		KeyOnly:        true,
	}

	it := txn.NewIterator(opt)
	defer it.Close()

	if isMax {
		seekKey := PrefixNext(prefix)
		if seekKey != nil {
			it.Seek(seekKey)
		} else {
			it.Seek(prefix)
		}
	} else {
		it.Seek(prefix)
	}

	if it.Valid() {
		k := it.Item().Key()
		if bytes.HasPrefix(k, prefix) {
			pk, err := DecodeKey(k)
			if err != nil {
				return nil, 0, false, err
			}
			return pk.Token, pk.Uid1, true, nil
		}
	}
	return nil, 0, false, nil
}
