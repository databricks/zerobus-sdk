package arrowproto

import (
	"bytes"
	"encoding/binary"
	"math"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
)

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

// ipcDictionaryPerRow bounds fixed-width values without reading the body. It
// walks uncompressed variable-width entries; non-native offsets need a copy.
func ipcDictionaryPerRow(header, batch flatbuffers.Table, body []byte, types map[int64]ipcDictionaryType) (perRow, bitmaps, overhead int64, ok bool) {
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
	_, compressed, err := ipcTableField(batch, recordBatchCompressionSlot, 4)
	if err != nil || compressed {
		return 0, 0, 0, false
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
	large := arrow.IsLargeBinaryLike(typ.value.ID())
	binary := arrow.IsBinaryLike(typ.value.ID()) || large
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
