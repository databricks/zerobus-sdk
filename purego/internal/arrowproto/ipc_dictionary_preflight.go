package arrowproto

import (
	"bytes"
	"encoding/binary"
	"io"
	"math"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
	"github.com/klauspost/compress/zstd"
	"github.com/pierrec/lz4/v4"
)

// Limit pre-admission scratch and scanning work for compressed offsets.
// Larger dictionaries use the coarse bound instead.
const maxDictionaryOffsetsBytes = 1 << 20

var dictionaryOffsetsDecoder = sync.OnceValues(func() (*zstd.Decoder, error) {
	return zstd.NewReader(nil,
		zstd.WithDecoderMaxMemory(maxDictionaryOffsetsBytes), zstd.WithDecodeAllCapLimit(true))
})

type ipcDictionaryType struct {
	value arrow.DataType
	uses  int64
	swap  bool
}

// ipcDictionaryTypes maps wire dictionary IDs to input fields. A shared ID is
// charged once for every field that uses it.
func ipcDictionaryTypes(message flatbuffers.Table, schema *arrow.Schema) (map[int64]ipcDictionaryType, error) {
	header, err := ipcMessageHeader(message)
	if err != nil {
		return nil, err
	}
	endianPos, present, err := ipcTableField(header, 4, 2)
	if err != nil {
		return nil, err
	}
	var wireEndian uint16
	if present {
		wireEndian = binary.LittleEndian.Uint16(header.Bytes[endianPos : endianPos+2])
	}
	if wireEndian > 1 {
		return nil, nil
	}
	swap := wireEndian != uint16(schema.Endianness())
	start, count, ok := ipcVector(header, 6, 4)
	if !ok || count != uint64(schema.NumFields()) {
		return nil, nil
	}
	types := make(map[int64]ipcDictionaryType)
	for i, field := range schema.Fields() {
		dict, isDict := field.Type.(*arrow.DictionaryType)
		if !isDict {
			continue
		}
		wireField, err := ipcIndirectTable(header.Bytes, start+uint64(i)*4)
		if err != nil {
			return nil, err
		}
		pos, present, err := ipcTableField(wireField, 12, 4)
		if err != nil {
			return nil, err
		}
		if !present {
			return nil, nil
		}
		encoding, err := ipcIndirectTable(header.Bytes, pos)
		if err != nil {
			return nil, err
		}
		id, ok := ipcInt64Field(encoding, 4)
		if !ok {
			return nil, nil
		}
		entry := types[id]
		if entry.value != nil && !arrow.TypeEqual(entry.value, dict.ValueType) {
			return nil, nil
		}
		entry.value = dict.ValueType
		entry.swap = swap
		entry.uses++
		types[id] = entry
	}
	return types, nil
}

func ipcInt64Field(table flatbuffers.Table, slot uint64) (int64, bool) {
	pos, present, err := ipcTableField(table, slot, 8)
	if err != nil {
		return 0, false
	}
	if !present {
		return 0, true
	}
	return int64(binary.LittleEndian.Uint64(table.Bytes[pos : pos+8])), true
}

func ipcVector(table flatbuffers.Table, slot, width uint64) (uint64, uint64, bool) {
	pos, present, err := ipcTableField(table, slot, 4)
	if err != nil || !present {
		return 0, 0, false
	}
	length := uint64(len(table.Bytes))
	vector := pos + uint64(binary.LittleEndian.Uint32(table.Bytes[pos:pos+4]))
	if vector > length || length-vector < 4 {
		return 0, 0, false
	}
	count := uint64(binary.LittleEndian.Uint32(table.Bytes[vector : vector+4]))
	start := vector + 4
	if count > (length-start)/width {
		return 0, 0, false
	}
	return start, count, true
}

// ipcDictionaryPerRow bounds fixed-width values without decoding buffers. It
// scans binary offsets, decompressing only that buffer when needed.
func ipcDictionaryPerRow(header, batch flatbuffers.Table, body []byte, types map[int64]ipcDictionaryType, codec int8, bodyLimit int64) (perRow, bitmaps, overhead int64, ok bool) {
	id, ok := ipcInt64Field(header, 4)
	if !ok {
		return 0, 0, 0, false
	}
	typ, ok := types[id]
	if !ok {
		return 0, 0, 0, false
	}
	if fixed, ok := typ.value.(arrow.FixedWidthDataType); ok {
		width, maps := int64(fixed.BitWidth()/8), int64(1)
		if fixed.BitWidth() < 8 {
			maps++
		}
		return saturatingProduct(width, typ.uses), saturatingProduct(maps, typ.uses), saturatingProduct(64, typ.uses), true
	}
	large := arrow.IsLargeBinaryLike(typ.value.ID())
	binary := arrow.IsBinaryLike(typ.value.ID()) || large
	if codec >= 0 {
		if !binary {
			return 0, 0, 0, false
		}
		return ipcCompressedBinaryDictionary(batch, body, typ, codec, bodyLimit, large)
	}
	nodes, nodeCount, ok := ipcVector(batch, recordBatchNodesSlot, 16)
	if !ok {
		return 0, 0, 0, false
	}
	buffers, bufferCount, ok := ipcVector(batch, recordBatchBuffersSlot, 16)
	if !ok {
		return 0, 0, 0, false
	}
	reader := ipcDictionaryBuffers{metadata: batch.Bytes, body: body, nodes: nodes, nodeCount: nodeCount, buffers: buffers, bufferCount: bufferCount, swap: typ.swap}
	data, ok := reader.read(typ.value)
	if !ok {
		return 0, 0, 0, false
	}
	defer data.Release()
	if reader.nodeCount != 0 || reader.bufferCount != 0 {
		return 0, 0, 0, false
	}
	count := max(data.Len(), 1)
	if ipcFixedDictionaryValue(typ.value) {
		count = 1
	} else if data.Len() > max(4096, len(body)) {
		// Malformed metadata can claim billions of values with no body bytes.
		return 0, 0, 0, false
	}
	seen := make(map[*memory.Buffer]struct{})
	var largest int64
	for i := 0; i < count; i++ {
		window := rowWindow{offset: int64(i), length: 1}
		if binary {
			first, last, valid := offsetRange(data, window, large)
			if !valid || len(data.Buffers()) < 3 || (data.Buffers()[2] == nil && last != 0) || (data.Buffers()[2] != nil && last > int64(data.Buffers()[2].Len())) {
				return 0, 0, 0, false
			}
			largest = max(largest, last-first)
		} else {
			largest = max(largest, dictionaryEntryBytes(data, window, seen))
		}
	}
	framing := saturatingProduct(bufferEntryCount(data), 32)
	if binary {
		width := int64(4)
		if large {
			width = 8
		}
		return saturatingProduct(saturatingSum(largest, width), typ.uses), typ.uses, saturatingProduct(saturatingSum(framing, width), typ.uses), true
	}
	return saturatingProduct(largest, typ.uses), 0, saturatingProduct(framing, typ.uses), true
}

func ipcCompressedBinaryDictionary(
	batch flatbuffers.Table,
	body []byte,
	typ ipcDictionaryType,
	codec int8,
	bodyLimit int64,
	large bool,
) (perRow, bitmaps, overhead int64, ok bool) {
	nodes, nodeCount, ok := ipcVector(batch, recordBatchNodesSlot, 16)
	if !ok || nodeCount != 1 {
		return 0, 0, 0, false
	}
	count := int64(binary.LittleEndian.Uint64(batch.Bytes[nodes : nodes+8]))
	nulls := int64(binary.LittleEndian.Uint64(batch.Bytes[nodes+8 : nodes+16]))
	width := int64(4)
	if large {
		width = 8
	}
	if count < 0 || nulls < 0 || nulls > count || count > math.MaxInt64/width-1 {
		return 0, 0, 0, false
	}
	expected := (count + 1) * width
	if bodyLimit <= 0 || expected > bodyLimit || expected > maxDictionaryOffsetsBytes {
		return 0, 0, 0, false
	}
	_, bufferCount, ok := ipcVector(batch, recordBatchBuffersSlot, 16)
	if !ok || bufferCount != 3 {
		return 0, 0, 0, false
	}
	offsetBuffer, ok := ipcBufferBytes(batch, body, 1)
	if !ok || len(offsetBuffer) < 8 {
		return 0, 0, 0, false
	}
	prefix := int64(binary.LittleEndian.Uint64(offsetBuffer[:8]))
	var offsets []byte
	if prefix == -1 {
		offsets = offsetBuffer[8:]
		if int64(len(offsets)) != expected {
			return 0, 0, 0, false
		}
	} else {
		if prefix < 0 || prefix != expected {
			return 0, 0, 0, false
		}
		offsets, ok = decompressDictionaryOffsets(codec, offsetBuffer[8:], int(expected), bodyLimit)
		if !ok {
			return 0, 0, 0, false
		}
	}

	var previous, largest int64
	var order binary.ByteOrder = binary.NativeEndian
	if typ.swap {
		if binary.NativeEndian.Uint16([]byte{1, 0}) == 1 {
			order = binary.BigEndian
		} else {
			order = binary.LittleEndian
		}
	}
	readOffset := func(index int64) int64 {
		start := int(index * width)
		if large {
			return int64(order.Uint64(offsets[start : start+8]))
		}
		return int64(int32(order.Uint32(offsets[start : start+4])))
	}
	previous = readOffset(0)
	if previous < 0 {
		return 0, 0, 0, false
	}
	for index := int64(1); index <= count; index++ {
		current := readOffset(index)
		if current < previous {
			return 0, 0, 0, false
		}
		largest = max(largest, current-previous)
		previous = current
	}
	dataLength, ok := ipcDictionaryBufferDecodedSize(batch, body, 2)
	if !ok || previous > dataLength {
		return 0, 0, 0, false
	}
	uses := typ.uses
	return saturatingProduct(saturatingSum(largest, width), uses), uses, saturatingProduct(3*32+width, uses), true
}

func ipcBufferBytes(batch flatbuffers.Table, body []byte, index uint64) ([]byte, bool) {
	buffers, count, ok := ipcVector(batch, recordBatchBuffersSlot, 16)
	if !ok || index >= count {
		return nil, false
	}
	position := buffers + index*16
	offset := int64(binary.LittleEndian.Uint64(batch.Bytes[position : position+8]))
	length := int64(binary.LittleEndian.Uint64(batch.Bytes[position+8 : position+16]))
	if offset < 0 || length < 0 || offset > int64(len(body)) || length > int64(len(body))-offset {
		return nil, false
	}
	return body[int(offset):int(offset+length)], true
}

func ipcDictionaryBufferDecodedSize(batch flatbuffers.Table, body []byte, index uint64) (int64, bool) {
	buffer, ok := ipcBufferBytes(batch, body, index)
	if !ok {
		return 0, false
	}
	if len(buffer) == 0 {
		return 0, true
	}
	if len(buffer) < 8 {
		return 0, false
	}
	prefix := int64(binary.LittleEndian.Uint64(buffer[:8]))
	switch {
	case prefix == -1:
		return int64(len(buffer) - 8), true
	case prefix < 0:
		return 0, false
	default:
		return prefix, true
	}
}

func decompressDictionaryOffsets(codec int8, data []byte, size int, bodyLimit int64) ([]byte, bool) {
	if size < 0 || int64(size) > bodyLimit || size > maxDictionaryOffsetsBytes {
		return nil, false
	}
	switch codec {
	case 0:
		if !smallLZ4Frame(data) {
			return nil, false
		}
		reader := lz4.NewReader(bytes.NewReader(data))
		decoded := make([]byte, size)
		if _, err := io.ReadFull(reader, decoded); err != nil {
			return nil, false
		}
		var extra [1]byte
		n, err := io.ReadFull(reader, extra[:])
		return decoded, n == 0 && err == io.EOF
	case 1:
		decoder, err := dictionaryOffsetsDecoder()
		if err != nil {
			return nil, false
		}
		decoded, err := decoder.DecodeAll(data, make([]byte, 0, size))
		return decoded, err == nil && len(decoded) == size
	default:
		return nil, false
	}
}

// smallLZ4Frame excludes large reader block buffers and concatenated frames.
// The latter matter because lz4.Reader automatically opens the next frame.
func smallLZ4Frame(data []byte) bool {
	if len(data) < 7 || binary.LittleEndian.Uint32(data[:4]) != 0x184D2204 {
		return false
	}
	flags, bd := data[4], data[5]
	blockID := (bd >> 4) & 7
	if flags>>6 != 1 || flags&3 != 0 || bd&0x8f != 0 || blockID < 4 || blockID > 5 {
		return false
	}
	pos := 7 // magic, FLG, BD, header checksum
	if flags&8 != 0 {
		pos += 8 // content size
	}
	for pos <= len(data)-4 {
		block := binary.LittleEndian.Uint32(data[pos : pos+4])
		pos += 4
		if block == 0 {
			if flags&4 != 0 {
				pos += 4 // content checksum
			}
			return pos == len(data)
		}
		length := uint64(block & 0x7fffffff)
		if flags&16 != 0 {
			length += 4 // block checksum
		}
		if length > uint64(len(data)-pos) {
			return false
		}
		pos += int(length)
	}
	return false
}

func ipcFixedDictionaryValue(typ arrow.DataType) bool {
	if typ.ID() == arrow.EXTENSION {
		return ipcFixedDictionaryValue(typ.(arrow.ExtensionType).StorageType())
	}
	if typ.ID() == arrow.NULL {
		return true
	}
	if _, ok := typ.(arrow.FixedWidthDataType); ok {
		return true
	}
	if typ.ID() != arrow.STRUCT && typ.ID() != arrow.FIXED_SIZE_LIST {
		return false
	}
	for _, field := range typ.(arrow.NestedType).Fields() {
		if !ipcFixedDictionaryValue(field.Type) {
			return false
		}
	}
	return true
}

type ipcDictionaryBuffers struct {
	metadata, body                         []byte
	nodes, nodeCount, buffers, bufferCount uint64
	swap                                   bool
}

func (r *ipcDictionaryBuffers) read(typ arrow.DataType) (*array.Data, bool) {
	if r.nodeCount == 0 {
		return nil, false
	}
	length := int64(binary.LittleEndian.Uint64(r.metadata[r.nodes : r.nodes+8]))
	nulls := int64(binary.LittleEndian.Uint64(r.metadata[r.nodes+8 : r.nodes+16]))
	r.nodes += 16
	r.nodeCount--
	if length < 0 || nulls < 0 || nulls > length || uint64(length) > uint64(math.MaxInt) {
		return nil, false
	}
	storage := typ
	for storage.ID() == arrow.EXTENSION {
		storage = storage.(arrow.ExtensionType).StorageType()
	}
	layout := storage.Layout()
	if layout.VariadicSpec != nil || uint64(len(layout.Buffers)) > r.bufferCount {
		return nil, false
	}
	buffers := make([]*memory.Buffer, 0, len(layout.Buffers))
	defer func() {
		for _, b := range buffers {
			if b != nil {
				b.Release()
			}
		}
	}()
	for index := range layout.Buffers {
		offset := int64(binary.LittleEndian.Uint64(r.metadata[r.buffers : r.buffers+8]))
		size := int64(binary.LittleEndian.Uint64(r.metadata[r.buffers+8 : r.buffers+16]))
		r.buffers += 16
		r.bufferCount--
		if offset < 0 || size < 0 || offset > int64(len(r.body)) || size > int64(len(r.body))-offset {
			return nil, false
		}
		if size == 0 {
			buffers = append(buffers, nil)
		} else {
			data := r.body[offset : offset+size]
			width := 0
			if index == 1 && r.swap {
				switch storage.ID() {
				case arrow.STRING, arrow.BINARY, arrow.LIST, arrow.MAP:
					width = 4
				case arrow.LARGE_STRING, arrow.LARGE_BINARY, arrow.LARGE_LIST:
					width = 8
				}
			}
			if width != 0 {
				if len(data)%width != 0 {
					return nil, false
				}
				data = bytes.Clone(data)
				for i := 0; i < len(data); i += width {
					for left, right := i, i+width-1; left < right; left, right = left+1, right-1 {
						data[left], data[right] = data[right], data[left]
					}
				}
			}
			buffers = append(buffers, memory.NewBufferBytes(data))
		}
	}
	var children []arrow.ArrayData
	defer func() {
		for _, child := range children {
			child.Release()
		}
	}()
	if nested, ok := storage.(arrow.NestedType); ok {
		for _, field := range nested.Fields() {
			child, ok := r.read(field.Type)
			if !ok {
				return nil, false
			}
			children = append(children, child)
		}
	}
	return array.NewData(typ, int(length), buffers, children, int(nulls), 0), true
}
