package flat

import (
	"encoding/binary"
	"sort"
)

const (
	RowEncodingVersionV1 byte = 0x01
	RowEncodingVersion   byte = 0x02 // V2: [Version:1B][SchemaVer:uvarint][Count:2B][Fields...]
)

// RowField represents a single packed scalar attribute inside a Node Row.
type RowField struct {
	AttrID   uint32
	ValType  byte
	ValBytes []byte
}

// EncodeNodeRow packs scalar attributes with SchemaVer = 0 (convenience wrapper).
func EncodeNodeRow(fields []RowField) []byte {
	return EncodeNodeRowWithVersion(0, fields)
}

// EncodeNodeRowWithVersion packs multiple scalar attributes of a single node into a compact,
// zero-reflection binary buffer sorted by AttrID, embedding SchemaVer as a compact uvarint:
//
//	[Version:1B=0x02][SchemaVer:uvarint][Count:2B] + Count * ([AttrID:4B][ValType:1B][ValLen:4B][ValBytes:ValLen])
func EncodeNodeRowWithVersion(schemaVer uint64, fields []RowField) []byte {
	if len(fields) > 1 {
		sort.Slice(fields, func(i, j int) bool {
			return fields[i].AttrID < fields[j].AttrID
		})
	}
	var verBuf [binary.MaxVarintLen64]byte
	verLen := binary.PutUvarint(verBuf[:], schemaVer)

	totalSize := 1 + verLen + 2
	for i := range fields {
		totalSize += 9 + len(fields[i].ValBytes)
	}
	buf := make([]byte, totalSize)
	buf[0] = RowEncodingVersion
	copy(buf[1:1+verLen], verBuf[:verLen])
	off := 1 + verLen
	binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(fields)))
	off += 2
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

// parseRowHeader parses the header of either V1 or V2 Node Row buffers.
func parseRowHeader(raw []byte) (schemaVer uint64, count int, fieldsOffset int, ok bool) {
	if len(raw) < 3 {
		return 0, 0, 0, false
	}
	switch raw[0] {
	case RowEncodingVersionV1:
		return 0, int(binary.BigEndian.Uint16(raw[1:3])), 3, true
	case RowEncodingVersion:
		ver, n := binary.Uvarint(raw[1:])
		if n <= 0 || 1+n+2 > len(raw) {
			return 0, 0, 0, false
		}
		cnt := int(binary.BigEndian.Uint16(raw[1+n : 1+n+2]))
		return ver, cnt, 1 + n + 2, true
	default:
		return 0, 0, 0, false
	}
}

// DecodeNodeRow unpacks all fields from a packed Node Row buffer into a map[attrID]RowField.
func DecodeNodeRow(raw []byte) map[uint32]RowField {
	_, fields := DecodeNodeRowWithVersion(raw)
	return fields
}

// DecodeNodeRowWithVersion unpacks the embedded SchemaVer and all fields from a packed Node Row buffer.
// Slices reference the input buffer directly (zero copy).
func DecodeNodeRowWithVersion(raw []byte) (uint64, map[uint32]RowField) {
	schemaVer, count, off, ok := parseRowHeader(raw)
	if !ok {
		return 0, nil
	}
	out := make(map[uint32]RowField, count)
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
	return schemaVer, out
}

// ExtractRowField locates a single AttrID inside a packed Node Row buffer without allocating a map.
func ExtractRowField(raw []byte, targetAttrID uint32) (valType byte, valBytes []byte, found bool) {
	_, count, off, ok := parseRowHeader(raw)
	if !ok {
		return 0, nil, false
	}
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
			return 0, nil, false
		}
		off += vl
	}
	return 0, nil, false
}
