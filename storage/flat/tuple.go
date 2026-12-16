package flat

import (
	"encoding/binary"
	"fmt"
	"math"
	"time"

	"github.com/dgryski/go-farm"
)

const (
	tupleTagNull   byte = 0x00
	tupleTagString byte = 0x01
	tupleTagInt64  byte = 0x02
	tupleTagFloat  byte = 0x03
	tupleTagBool   byte = 0x04
	tupleTagTime   byte = 0x05
)

// CompositeAttrID derives a deterministic virtual AttrID for a composite index
// so it cleanly reuses KeyTypeIndex (0x04) and KeyTypeUnique (0x05) keyspaces.
func CompositeAttrID(typeName, indexName string) uint32 {
	return farm.Fingerprint32([]byte("__cidx:" + typeName + "." + indexName))
}

// NullIndexAttrID derives a deterministic virtual AttrID for tracking NULL values
// of an ordered scalar index so ASC/DESC index scans preserve NULL rows (NULLS FIRST / LAST)
// and `isNull: true` can execute in O(log N + K) without altering existing value index keys.
func NullIndexAttrID(predicate string) uint32 {
	return farm.Fingerprint32([]byte("__nullidx:" + predicate))
}

// IndexAttrPrefix builds the 11-byte prefix for scanning all index keys of (shardID, ns, attrID).
func IndexAttrPrefix(shardID uint16, ns uint32, attrID uint32) []byte {
	buf := make([]byte, 11)
	writeHeader(buf, shardID, ns, KeyTypeIndex)
	binary.BigEndian.PutUint32(buf[7:11], attrID)
	return buf
}

// EncodeCompositeTuple encodes an ordered slice of scalar values into a single
// byte slice whose lexicographical order strictly matches logical tuple order.
func EncodeCompositeTuple(vals []any) ([]byte, error) {
	buf := make([]byte, 0, len(vals)*12)
	for _, v := range vals {
		var err error
		buf, err = appendTupleElem(buf, v)
		if err != nil {
			return nil, err
		}
	}
	return buf, nil
}

func appendTupleElem(buf []byte, v any) ([]byte, error) {
	if v == nil {
		return append(buf, tupleTagNull), nil
	}
	switch val := v.(type) {
	case string:
		buf = append(buf, tupleTagString)
		for i := 0; i < len(val); i++ {
			b := val[i]
			if b == 0x00 {
				buf = append(buf, 0x00, 0xFF)
			} else {
				buf = append(buf, b)
			}
		}
		buf = append(buf, 0x00, 0x00)
		return buf, nil
	case int:
		return appendOrderedInt64(buf, int64(val)), nil
	case int64:
		return appendOrderedInt64(buf, val), nil
	case int32:
		return appendOrderedInt64(buf, int64(val)), nil
	case uint64:
		return appendOrderedInt64(buf, int64(val)), nil
	case float64:
		return appendOrderedFloat64(buf, val), nil
	case float32:
		return appendOrderedFloat64(buf, float64(val)), nil
	case bool:
		if val {
			return append(buf, tupleTagBool, 0x01), nil
		}
		return append(buf, tupleTagBool, 0x00), nil
	case time.Time:
		buf = append(buf, tupleTagTime)
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(val.UTC().UnixNano())^(1<<63))
		return append(buf, b[:]...), nil
	default:
		return nil, fmt.Errorf("flat: unsupported composite tuple type %T", v)
	}
}

func appendOrderedInt64(buf []byte, v int64) []byte {
	buf = append(buf, tupleTagInt64)
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], uint64(v)^(1<<63))
	return append(buf, b[:]...)
}

func appendOrderedFloat64(buf []byte, v float64) []byte {
	buf = append(buf, tupleTagFloat)
	bits := math.Float64bits(v)
	if bits&(1<<63) != 0 {
		bits = ^bits
	} else {
		bits ^= 1 << 63
	}
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], bits)
	return append(buf, b[:]...)
}

// DecodeCompositeTuple decodes an order-preserving composite tuple back into
// native Go scalar values (used by Index-Only Covering Scans to skip row fetches).
func DecodeCompositeTuple(raw []byte) ([]any, error) {
	var out []any
	pos := 0
	for pos < len(raw) {
		tag := raw[pos]
		pos++
		switch tag {
		case tupleTagNull:
			out = append(out, nil)
		case tupleTagString:
			sb := make([]byte, 0, 16)
			terminated := false
			for pos < len(raw) {
				b := raw[pos]
				pos++
				if b == 0x00 {
					if pos >= len(raw) {
						return nil, fmt.Errorf("flat: truncated string escape in tuple")
					}
					next := raw[pos]
					pos++
					if next == 0x00 {
						terminated = true
						break
					}
					if next == 0xFF {
						sb = append(sb, 0x00)
						continue
					}
					return nil, fmt.Errorf("flat: invalid string escape 0x00 0x%02x in tuple", next)
				}
				sb = append(sb, b)
			}
			if !terminated {
				return nil, fmt.Errorf("flat: unterminated string in tuple")
			}
			out = append(out, string(sb))
		case tupleTagInt64:
			if pos+8 > len(raw) {
				return nil, fmt.Errorf("flat: truncated int64 in tuple")
			}
			u := binary.BigEndian.Uint64(raw[pos : pos+8])
			pos += 8
			out = append(out, int64(u^(1<<63)))
		case tupleTagFloat:
			if pos+8 > len(raw) {
				return nil, fmt.Errorf("flat: truncated float64 in tuple")
			}
			bits := binary.BigEndian.Uint64(raw[pos : pos+8])
			pos += 8
			if bits&(1<<63) != 0 {
				bits ^= 1 << 63
			} else {
				bits = ^bits
			}
			out = append(out, math.Float64frombits(bits))
		case tupleTagBool:
			if pos >= len(raw) {
				return nil, fmt.Errorf("flat: truncated bool in tuple")
			}
			out = append(out, raw[pos] != 0)
			pos++
		case tupleTagTime:
			if pos+8 > len(raw) {
				return nil, fmt.Errorf("flat: truncated time in tuple")
			}
			u := binary.BigEndian.Uint64(raw[pos : pos+8])
			pos += 8
			out = append(out, time.Unix(0, int64(u^(1<<63))).UTC())
		default:
			return nil, fmt.Errorf("flat: unknown tuple tag 0x%02x", tag)
		}
	}
	return out, nil
}
