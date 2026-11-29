package flat

import (
	"encoding/binary"
	"sort"
)

const RowEncodingVersion byte = 0x01

// RowField represents a single packed scalar attribute inside a Node Row.
type RowField struct {
	AttrID   uint32
	ValType  byte
	ValBytes []byte
}

// EncodeNodeRow packs multiple scalar attributes of a single node into a compact,
// zero-reflection binary buffer sorted by AttrID:
//
//	[Version:1B][Count:2B] + Count * ([AttrID:4B][ValType:1B][ValLen:4B][ValBytes:ValLen])
func EncodeNodeRow(fields []RowField) []byte {
	if len(fields) > 1 {
		sort.Slice(fields, func(i, j int) bool {
			return fields[i].AttrID < fields[j].AttrID
		})
	}
	totalSize := 3
	for i := range fields {
		totalSize += 9 + len(fields[i].ValBytes)
	}
	buf := make([]byte, totalSize)
	buf[0] = RowEncodingVersion
	binary.BigEndian.PutUint16(buf[1:3], uint16(len(fields)))
	off := 3
	for i := range fields {
		f := &fields[i]
		binary.BigEndian.PutUint32(buf[off:off+4], f.AttrID)
		buf[off+4] = f.ValType
		binary.BigEndian.PutUint32(buf[off+5:off+9], uint32(len(f.ValBytes)))
		off += 9
		copy(buf[off:off+len(f.ValBytes)], f.ValBytes)
		off += len(f.ValBytes)
	}
	return buf
}

// DecodeNodeRow unpacks all fields from a packed Node Row buffer into a map[attrID]RowField.
// Slices reference the input buffer directly (zero copy).
func DecodeNodeRow(raw []byte) map[uint32]RowField {
	if len(raw) < 3 || raw[0] != RowEncodingVersion {
		return nil
	}
	count := int(binary.BigEndian.Uint16(raw[1:3]))
	out := make(map[uint32]RowField, count)
	off := 3
	for i := 0; i < count && off+9 <= len(raw); i++ {
		attrID := binary.BigEndian.Uint32(raw[off : off+4])
		valType := raw[off+4]
		valLen := int(binary.BigEndian.Uint32(raw[off+5 : off+9]))
		off += 9
		if off+valLen > len(raw) {
			break
		}
		out[attrID] = RowField{
			AttrID:   attrID,
			ValType:  valType,
			ValBytes: raw[off : off+valLen],
		}
		off += valLen
	}
	return out
}

// ExtractRowField locates a single AttrID inside a packed Node Row buffer without allocating a map.
func ExtractRowField(raw []byte, targetAttrID uint32) (valType byte, valBytes []byte, found bool) {
	if len(raw) < 3 || raw[0] != RowEncodingVersion {
		return 0, nil, false
	}
	count := int(binary.BigEndian.Uint16(raw[1:3]))
	off := 3
	for i := 0; i < count && off+9 <= len(raw); i++ {
		attrID := binary.BigEndian.Uint32(raw[off : off+4])
		vt := raw[off+4]
		vl := int(binary.BigEndian.Uint32(raw[off+5 : off+9]))
		off += 9
		if off+vl > len(raw) {
			break
		}
		if attrID == targetAttrID {
			return vt, raw[off : off+vl], true
		}
		if attrID > targetAttrID {
			// Fields are sorted by AttrID, so we can stop early!
			return 0, nil, false
		}
		off += vl
	}
	return 0, nil, false
}
