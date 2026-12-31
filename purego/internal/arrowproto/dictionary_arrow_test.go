//go:build zerobus_arrow

package arrowproto

import (
	"encoding/binary"
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/endian"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
)

type wrappedDictionary struct{ arrow.Array }

func estimateAndEncodeDictionary(t *testing.T, p *Protocol, batch arrow.RecordBatch, input []byte) (int64, *Payload) {
	t.Helper()
	var estimate int64
	var payload *Payload
	var err error
	if input == nil {
		estimate, err = p.EstimateRecordBatchRetainedSize(batch)
		if err == nil {
			payload, err = p.EncodeRecordBatch(batch)
		}
	} else {
		estimate, err = p.EstimateIPCRetainedSize(input)
		if err == nil {
			payload, err = p.EncodeIPC(input)
		}
	}
	requireNoError(t, err)
	if estimate < payload.RetainedSize() {
		t.Fatalf("estimate %d < retained %d", estimate, payload.RetainedSize())
	}
	return estimate, payload
}

func requireNoError(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func newDictionaryProtocol(t *testing.T, schema *arrow.Schema, mem memory.Allocator) *Protocol {
	t.Helper()
	p, err := New(schema, Options{Allocator: mem})
	requireNoError(t, err)
	return p
}

func newDictionaryColumn(indexType arrow.DataType, values, indices arrow.Array) *array.Dictionary {
	typ := &arrow.DictionaryType{IndexType: indexType, ValueType: values.DataType()}
	return array.NewDictionaryArray(typ, indices, values)
}

func buildTestArray(builder interface {
	NewArray() arrow.Array
	Release()
}) arrow.Array {
	values := builder.NewArray()
	builder.Release()
	return values
}

func decodeDictionary(t *testing.T, p *Protocol, input []byte) arrow.RecordBatch {
	t.Helper()
	decoded, err := p.decodeCanonicalIPC(input)
	requireNoError(t, err)
	return decoded
}

// newDictionaryRecord releases input arrays after the dictionary retains them.
func newDictionaryRecord(t *testing.T, mem memory.Allocator, indexType arrow.DataType,
	values, indices arrow.Array, nullable bool) (*arrow.Schema, arrow.RecordBatch, *Protocol) {
	t.Helper()
	typ := &arrow.DictionaryType{IndexType: indexType, ValueType: values.DataType()}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ, Nullable: nullable}}, nil)
	p := newDictionaryProtocol(t, schema, mem)
	column := array.NewDictionaryArray(typ, indices, values)
	values.Release()
	indices.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, int64(column.Len()))
	column.Release()
	return schema, batch, p
}

func TestWrappedDictionaryHydratesAndReserves(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, original := dictionaryBatch(t, mem, 1024, 1, 1024)
	defer original.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{wrappedDictionary{original.Column(0)}}, original.NumRows())
	defer batch.Release()
	p := newDictionaryProtocol(t, schema, mem)
	estimateAndEncodeDictionary(t, p, batch, nil)
}

func TestDictionaryUnsupportedValueTypesRejected(t *testing.T) {
	wide := arrow.FixedWidthTypes.MonthDayNanoInterval
	union := arrow.SparseUnionOf([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0})
	const unsupportedSuffix = " is not supported by Flight hydration"
	extensionType := extensions.NewOpaqueType(arrow.BinaryTypes.String, "text", "test")
	extensionError := "arrow protocol: dictionary extension values are not supported by Flight hydration"
	wideList := arrow.ListOf(wide)
	wideStruct := arrow.StructOf(arrow.Field{Name: "c", Type: wide})
	tests := []struct {
		name string
		typ  arrow.DataType
		want string
	}{
		{"union", union, "arrow protocol: dictionary value type " + union.String() + unsupportedSuffix},
		{"extension", extensionType, extensionError},
		{"null", arrow.Null, "arrow protocol: dictionary value type null" + unsupportedSuffix},
		{"wide", wide, "arrow protocol: dictionary value type month_day_nano_interval" + unsupportedSuffix},
		{"wide list child", wideList, "arrow protocol: dictionary value type " + wideList.String() + unsupportedSuffix},
		{"wide struct child", wideStruct, "arrow protocol: dictionary value type " + wideStruct.String() + unsupportedSuffix},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			dict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: test.typ}
			_, err := New(arrow.NewSchema([]arrow.Field{{Name: "value", Type: dict}}, nil), Options{})
			assertInvalidIPC(t, err, test.want)
		})
	}
}

func TestDictionaryIPCNonNativeEndian(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, batch := dictionaryBatch(t, mem, 2, 2, 500)
	defer batch.Release()
	foreign := schema.WithEndianness(endian.NonNativeEndian)
	foreignBatch := array.NewRecordBatch(foreign, batch.Columns(), batch.NumRows())
	defer foreignBatch.Release()
	input := serializeRecords(t, foreign, foreignBatch)

	// The writer does not swap buffers for a non-native schema. Swap the
	// dictionary offsets and the record indices to make a foreign-endian IPC.
	flipBuffer := func(meta flatbuffers.Table, body []byte, index uint64) {
		start, count, ok := ipcVector(meta, recordBatchBuffersSlot, 16)
		if !ok || index >= count {
			t.Fatal("missing IPC buffer")
		}
		entry := start + index*16
		offset := binary.LittleEndian.Uint64(meta.Bytes[entry : entry+8])
		length := binary.LittleEndian.Uint64(meta.Bytes[entry+8 : entry+16])
		data := body[offset : offset+length]
		for i := 0; i < len(data); i += 4 {
			data[i], data[i+1], data[i+2], data[i+3] = data[i+3], data[i+2], data[i+1], data[i]
		}
	}
	position := 8 + int(binary.LittleEndian.Uint32(input[4:8]))
	metadataLength := int(binary.LittleEndian.Uint32(input[position+4 : position+8]))
	message, err := ipcRootTable(input[position+8 : position+8+metadataLength])
	requireNoError(t, err)
	header, err := ipcMessageHeader(message)
	requireNoError(t, err)
	dictionary, err := ipcDictionaryRecordBatch(header)
	requireNoError(t, err)
	bodyLength, ok := ipcInt64Field(message, messageBodyLengthSlot)
	if !ok {
		t.Fatal("missing body length")
	}
	body := input[position+8+metadataLength : position+8+metadataLength+int(bodyLength)]
	flipBuffer(dictionary, body, 1)
	_, record, body := ipcBatchParts(t, input)
	flipBuffer(record, body, 1)

	p := newDictionaryProtocol(t, schema, mem)
	expansion, err := preflightIPCExpansion(input, p.inputSchema)
	requireNoError(t, err)
	if expansion.dictionaryPerRow >= 1000 {
		t.Fatalf("non-native dictionary bound = %d, want below 1000", expansion.dictionaryPerRow)
	}
	estimateAndEncodeDictionary(t, p, foreignBatch, input)
}

func TestDictionaryIPCDoesNotRetainUnusedValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	for i := 0; i < 1024; i++ {
		values.Append(strings.Repeat("x", 1024))
	}
	dictionary := buildTestArray(values)
	indices := array.NewInt32Builder(mem)
	indices.AppendValues([]int32{0, 1}, nil)
	indexArray := buildTestArray(indices)
	schema, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int32, dictionary, indexArray, false)
	defer batch.Release()
	estimate, typed := estimateAndEncodeDictionary(t, p, batch, nil)
	if estimate >= 1<<20 {
		t.Fatalf("typed estimate %d, retained %d", estimate, typed.RetainedSize())
	}
	input := serializeRecords(t, schema, batch)
	_, payload := estimateAndEncodeDictionary(t, p, batch, input)
	if len(input) < 1<<20 || payload.RetainedSize() > 2*int64(len(payload.ipcBytes))+1024 {
		t.Fatalf("input %d, output %d, retained %d", len(input), len(payload.ipcBytes), payload.RetainedSize())
	}
}

func TestDictionaryHydrationAdmissionChargesExpansion(t *testing.T) {
	const rows = 2048
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, batch := dictionaryBatch(t, mem, rows, 1, 2048)
	defer batch.Release()
	p := newDictionaryProtocol(t, schema, mem)
	input := serializeRecords(t, schema, batch)
	for _, method := range []string{"typed", "ipc"} {
		t.Run(method, func(t *testing.T) {
			data := input
			if method == "typed" {
				data = nil
			}
			estimate, payload := estimateAndEncodeDictionary(t, p, batch, data)
			if estimate < payload.RetainedSize() || payload.RetainedSize() < int64(len(input))*100 {
				t.Fatalf("estimate = %d, hydrated = %d, input = %d", estimate, payload.RetainedSize(), len(input))
			}
			suffix, err := p.Slice(payload, 3)
			if err != nil {
				t.Fatalf("Slice: %v", err)
			}
			got := decodeDictionary(t, p, suffix.IPCBytes())
			defer got.Release()
			values := got.Column(0).(*array.String)
			if values.Len() != rows-3 || values.Value(0) != strings.Repeat("a", 2048) {
				t.Fatalf("unexpected sliced values")
			}
		})
	}
}

func TestDictionaryInvalidIndexIsRejected(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	dictionary := buildTestArray(values)
	indices := array.NewInt8Builder(mem)
	indices.Append(2)
	indexArray := buildTestArray(indices)
	schema, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, dictionary, indexArray, true)
	defer batch.Release()
	_, err := p.EstimateRecordBatchRetainedSize(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
	_, err = p.EncodeRecordBatch(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
	_, err = p.EncodeIPC(serializeRecords(t, schema, batch))
	assertInvalidIPCContains(t, err, "arrow protocol: IPC RecordBatch is invalid:", "out of bounds index")
}

// typedColumn reports data as its own, whatever the array it wraps holds.
type typedColumn struct {
	arrow.Array
	data arrow.ArrayData
}

func (c typedColumn) DataType() arrow.DataType { return c.data.DataType() }
func (c typedColumn) Data() arrow.ArrayData    { return c.data }

// columnBatch is a RecordBatch that keeps its schema but reports other columns.
type columnBatch struct {
	arrow.RecordBatch
	cols []arrow.Array
}

func (b columnBatch) Columns() []arrow.Array   { return b.cols }
func (b columnBatch) Column(i int) arrow.Array { return b.cols[i] }
func (b columnBatch) NumCols() int64           { return int64(len(b.cols)) }

// A custom RecordBatch can report a dictionary column whose index type is not
// an integer; it is rejected, not read as fixed-width indices.
func TestDictionaryNonIntegerIndexTypeIsRejected(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	dictionary := buildTestArray(values)
	indices := array.NewInt8Builder(mem)
	indices.Append(0)
	indexArray := buildTestArray(indices)
	_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, dictionary, indexArray, true)
	defer batch.Release()
	strings := array.NewStringBuilder(mem)
	strings.Append("0")
	stringIndices := buildTestArray(strings)
	defer stringIndices.Release()
	data := array.NewDataWithDictionary(
		&arrow.DictionaryType{IndexType: arrow.BinaryTypes.String, ValueType: arrow.BinaryTypes.String},
		1, stringIndices.Data().Buffers(), 0, 0, batch.Column(0).Data().Dictionary().(*array.Data))
	defer data.Release()
	custom := columnBatch{RecordBatch: batch, cols: []arrow.Array{typedColumn{batch.Column(0), data}}}
	// The core asks for the estimate before it encodes.
	_, err := p.EstimateRecordBatchRetainedSize(custom)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "is not an integer type")
	_, err = p.EncodeRecordBatch(custom)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "is not an integer type")
}

func TestDictionarySignedIndexBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name         string
		typ          arrow.DataType
		count, index int
		valid        bool
	}{
		{"int8 boundary", arrow.PrimitiveTypes.Int8, 128, 127, true},
		{"int8 out of bounds", arrow.PrimitiveTypes.Int8, 127, 127, false},
		{"int8 negative", arrow.PrimitiveTypes.Int8, 128, -128, false},
		{"int16 boundary", arrow.PrimitiveTypes.Int16, 32768, 32767, true},
		{"int16 out of bounds", arrow.PrimitiveTypes.Int16, 32767, 32767, false},
		{"int16 negative", arrow.PrimitiveTypes.Int16, 32768, -1, false},
		// Raw 128 and 32768 are below the dictionary length; only the sign
		// makes them invalid.
		{"int8 negative in range", arrow.PrimitiveTypes.Int8, 200, -128, false},
		{"int16 negative in range", arrow.PrimitiveTypes.Int16, 40000, -32768, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			values := array.NewStringBuilder(mem)
			for range tc.count {
				values.Append("v")
			}
			var indices arrow.Array
			if tc.typ.ID() == arrow.INT8 {
				b := array.NewInt8Builder(mem)
				b.Append(int8(tc.index))
				indices = buildTestArray(b)
			} else {
				b := array.NewInt16Builder(mem)
				b.Append(int16(tc.index))
				indices = buildTestArray(b)
			}
			schema, batch, p := newDictionaryRecord(t, mem, tc.typ, buildTestArray(values), indices, false)
			defer batch.Release()
			input := serializeRecords(t, schema, batch)
			for _, method := range []string{"typed", "ipc"} {
				t.Run(method, func(t *testing.T) {
					var err error
					if method == "typed" {
						_, err = p.EncodeRecordBatch(batch)
					} else {
						_, err = p.EncodeIPC(input)
					}
					if tc.valid {
						requireNoError(t, err)
					} else {
						assertInvalidIPCContains(t, err, "arrow protocol: ", "out of bounds index")
					}
				})
			}
		})
	}
}

// take never reads the index under a null slot, so any raw value there is
// accepted, for unsigned and small signed dictionaries alike.
func TestDictionaryIndexUnderNullSlotIsNotRead(t *testing.T) {
	for _, tc := range []struct {
		name string
		typ  arrow.DataType
		raw  byte
	}{
		{"uint8 255", arrow.PrimitiveTypes.Uint8, 255},
		{"int8 -1", arrow.PrimitiveTypes.Int8, 0xff},
		{"int8 127", arrow.PrimitiveTypes.Int8, 127},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			values := array.NewStringBuilder(mem)
			values.Append("v")
			indexData := array.NewData(tc.typ, 2, []*memory.Buffer{
				memory.NewBufferBytes([]byte{0b01}), memory.NewBufferBytes([]byte{0, tc.raw}),
			}, nil, 1, 0)
			indices := array.MakeFromData(indexData)
			indexData.Release()
			schema, batch, p := newDictionaryRecord(t, mem, tc.typ, buildTestArray(values), indices, true)
			defer batch.Release()
			input := serializeRecords(t, schema, batch)
			if _, err := p.EncodeRecordBatch(batch); err != nil {
				t.Errorf("typed: %v", err)
			}
			if _, err := p.EncodeIPC(input); err != nil {
				t.Errorf("ipc: %v", err)
			}
		})
	}
}

// With a null count of 0, arrow-go's take reads every index, so a zeroed
// validity bitmap must not hide an out-of-range index.
func TestDictionaryIndexIgnoresBitmapWithoutNulls(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	for range 200 {
		values.Append("v")
	}
	indexData := array.NewData(arrow.PrimitiveTypes.Int8, 1, []*memory.Buffer{
		memory.NewBufferBytes([]byte{0}), memory.NewBufferBytes([]byte{0xff}),
	}, nil, 0, 0)
	indices := array.MakeFromData(indexData)
	indexData.Release()
	_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, buildTestArray(values), indices, false)
	defer batch.Release()
	_, err := p.EstimateRecordBatchRetainedSize(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
	_, err = p.EncodeRecordBatch(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
}

// The fast-path bound of a signed index compares as uint64, so a 64-bit
// index does not wrap to a negative bound.
func TestSignedIndexFits(t *testing.T) {
	for _, tc := range []struct {
		n    int
		bits uint
		want bool
	}{
		{127, 8, true},
		{128, 8, false},
		{1<<15 - 1, 16, true},
		{1 << 15, 16, false},
		{1<<31 - 1, 32, true},
		{1 << 31, 32, false},
		{0, 64, true},
		{math.MaxInt, 64, true},
		{-1, 64, false},
	} {
		if got := signedIndexFits(tc.n, tc.bits); got != tc.want {
			t.Errorf("signedIndexFits(%d, %d) = %v, want %v", tc.n, tc.bits, got, tc.want)
		}
	}
}

// A dictionary long enough for the signed-index path still checks its values.
func TestDictionarySignedIndexPathValidatesValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	values.Append("\xff")
	for range 200 {
		values.Append("v")
	}
	indices := array.NewInt8Builder(mem)
	indices.Append(0)
	schema, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, buildTestArray(values), buildTestArray(indices), false)
	defer batch.Release()
	_, err := p.EncodeRecordBatch(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "not valid utf8")
	_, err = p.EncodeIPC(serializeRecords(t, schema, batch))
	assertInvalidIPCContains(t, err, "arrow protocol: IPC RecordBatch is invalid:", "not valid utf8")
}

func TestDictionaryListValuesHydrate(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	lists := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
	values := lists.ValueBuilder().(*array.Int32Builder)
	lists.Append(true)
	values.AppendValues([]int32{1, 2}, nil)
	lists.Append(true)
	values.Append(3)
	dictionary := buildTestArray(lists)
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{1, 0, 0}, []bool{true, false, true})
	indexArray := buildTestArray(indices)
	_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, dictionary, indexArray, true)
	defer batch.Release()
	_, payload := estimateAndEncodeDictionary(t, p, batch, nil)
	decoded := decodeDictionary(t, p, payload.IPCBytes())
	defer decoded.Release()
	got := decoded.Column(0).(*array.List)
	firstStart, firstEnd := got.ValueOffsets(0)
	lastStart, lastEnd := got.ValueOffsets(2)
	gotValues := got.ListValues().(*array.Int32)
	first, last := int(firstStart), int(lastStart)
	if !got.IsNull(1) || firstEnd-firstStart != 1 || lastEnd-lastStart != 2 ||
		gotValues.Value(first) != 3 || gotValues.Value(last) != 1 || gotValues.Value(last+1) != 2 {
		t.Fatalf("hydrated list values = %v", got)
	}
}

func TestDictionaryHydrationWithNullDictionaryValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	values.AppendNull()
	dictionary := buildTestArray(values)
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{0, 1, 0}, []bool{true, true, false})
	indexArray := buildTestArray(indices)
	_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, dictionary, indexArray, true)
	defer batch.Release()
	payload, err := p.EncodeRecordBatch(batch)
	requireNoError(t, err)
	decoded := decodeDictionary(t, p, payload.IPCBytes())
	defer decoded.Release()
	got := decoded.Column(0).(*array.String)
	if got.Value(0) != "valid" || !got.IsNull(1) || !got.IsNull(2) {
		t.Fatalf("hydrated values = %v", got)
	}
}

func TestDictionaryIndexWidths(t *testing.T) {
	for _, test := range []struct {
		name  string
		typ   arrow.DataType
		width int
		value uint64
	}{
		{"int16", arrow.PrimitiveTypes.Int16, 2, 32700},
		{"uint16", arrow.PrimitiveTypes.Uint16, 2, 65000},
		{"int64", arrow.PrimitiveTypes.Int64, 8, 1 << 40},
		{"uint64", arrow.PrimitiveTypes.Uint64, 8, 1<<63 + 7},
	} {
		t.Run(test.name, func(t *testing.T) {
			bytes := make([]byte, test.width)
			if test.width == 2 {
				binary.NativeEndian.PutUint16(bytes, uint16(test.value))
			} else {
				binary.NativeEndian.PutUint64(bytes, test.value)
			}
			buffer := memory.NewBufferBytes(bytes)
			defer buffer.Release()
			typ := &arrow.DictionaryType{IndexType: test.typ, ValueType: arrow.BinaryTypes.String}
			data := array.NewData(typ, 1, []*memory.Buffer{nil, buffer}, nil, 0, 0)
			defer data.Release()
			got, valid, ok := dictionaryIndex(data, 0)
			if !ok || !valid || got != test.value {
				t.Fatalf("index = %d, valid = %t, ok = %t", got, valid, ok)
			}
		})
	}
}

func TestMixedDictionaryColumns(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	strType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	intType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.PrimitiveTypes.Int32}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32},
		{Name: "text", Type: strType},
		{Name: "number", Type: intType},
	}, nil)
	ids := array.NewInt32Builder(mem)
	ids.AppendValues([]int32{10, 20, 30}, nil)
	text := array.NewBuilder(mem, strType).(*array.BinaryDictionaryBuilder)
	for _, value := range []string{"a", "bb", "a"} {
		requireNoError(t, text.AppendString(value))
	}
	number := array.NewBuilder(mem, intType).(*array.Int32DictionaryBuilder)
	for _, value := range []int32{7, 8, 7} {
		requireNoError(t, number.Append(value))
	}
	columns := []arrow.Array{buildTestArray(ids), buildTestArray(text), buildTestArray(number)}
	batch := array.NewRecordBatch(schema, columns, 3)
	for _, column := range columns {
		column.Release()
	}
	defer batch.Release()
	p := newDictionaryProtocol(t, schema, mem)
	input := serializeRecords(t, schema, batch)
	for _, method := range []string{"typed", "ipc"} {
		t.Run(method, func(t *testing.T) {
			data := input
			if method == "typed" {
				data = nil
			}
			_, payload := estimateAndEncodeDictionary(t, p, batch, data)
			decoded := decodeDictionary(t, p, payload.IPCBytes())
			defer decoded.Release()
			for i := 0; i < 3; i++ {
				if decoded.Column(0).(*array.Int32).Value(i) != []int32{10, 20, 30}[i] ||
					decoded.Column(1).(*array.String).Value(i) != []string{"a", "bb", "a"}[i] ||
					decoded.Column(2).(*array.Int32).Value(i) != []int32{7, 8, 7}[i] {
					t.Fatalf("columns differ at row %d", i)
				}
			}
		})
	}
}

func TestDictionaryHydrationRoundTrip(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	dict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dict, Nullable: true}}, nil)
	builder := array.NewBuilder(mem, dict).(*array.BinaryDictionaryBuilder)
	requireNoError(t, builder.AppendString("one"))
	builder.AppendNull()
	requireNoError(t, builder.AppendString("two"))
	requireNoError(t, builder.AppendString("one"))
	column := buildTestArray(builder)
	metadata := arrow.NewMetadata([]string{"source"}, []string{"test"})
	batch := array.NewRecordBatchWithMetadata(schema, []arrow.Array{column}, 4, metadata)
	column.Release()
	defer batch.Release()
	protocol := newDictionaryProtocol(t, schema, mem)
	hydrated, err := protocol.hydrateBatch(batch)
	requireNoError(t, err)
	gotMetadata := hydrated.(interface{ Metadata() arrow.Metadata }).Metadata()
	hydrated.Release()
	if !gotMetadata.Equal(metadata) {
		t.Fatalf("hydrated metadata = %v, want %v", gotMetadata, metadata)
	}
	tests := []struct {
		name  string
		input []byte
	}{
		{name: "typed"},
		{name: "ipc", input: serializeRecords(t, schema, batch)},
		{name: "ipc lz4", input: serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithLZ4()}, batch)},
		{name: "ipc zstd", input: serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, batch)},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, payload := estimateAndEncodeDictionary(t, protocol, batch, test.input)
			frames, _, err := protocol.EncodeFlightData(payload, 0)
			if err != nil {
				t.Fatalf("EncodeFlightData: %v", err)
			}
			frames = append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
			reader, err := flight.NewRecordReader(&flightFrameReader{frames: frames}, ipc.WithAllocator(mem))
			requireNoError(t, err)
			defer reader.Release()
			if !arrow.TypeEqual(reader.Schema().Field(0).Type, arrow.BinaryTypes.String) {
				t.Fatalf("wire type = %v, want string", reader.Schema().Field(0).Type)
			}
			if !reader.Next() {
				t.Fatalf("read batch: %v", reader.Err())
			}
			values := reader.RecordBatch().Column(0).(*array.String)
			if values.Len() != 4 || values.Value(0) != "one" || !values.IsNull(1) ||
				values.Value(2) != "two" || values.Value(3) != "one" {
				t.Fatalf("hydrated values = %v", values)
			}
			if reader.Next() || reader.Err() != nil {
				t.Fatalf("finish reader: %v", reader.Err())
			}
		})
	}
}

func TestDictionaryTypedAdmissionBoundsHydration(t *testing.T) {
	for _, name := range []string{
		"int64", "bool", "string", "binary", "large string",
		"large binary", "list", "fixed list", "extension list", "extension fixed list",
	} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			var values arrow.Array
			switch name {
			case "int64":
				b := array.NewInt64Builder(mem)
				b.AppendValues([]int64{1, 2, 3}, []bool{true, false, true})
				values = buildTestArray(b)
			case "bool":
				b := array.NewBooleanBuilder(mem)
				b.AppendValues([]bool{true, false, true}, []bool{true, false, true})
				values = buildTestArray(b)
			case "fixed list", "extension fixed list":
				b := array.NewFixedSizeListBuilder(mem, 200, arrow.BinaryTypes.String)
				child := b.ValueBuilder().(*array.StringBuilder)
				for j := 0; j < 3; j++ {
					b.Append(true)
					for i := 0; i < 200; i++ {
						child.Append("x")
					}
				}
				values = buildTestArray(b)
				if name == "extension fixed list" {
					storage := values
					typ := extensions.NewOpaqueType(storage.DataType(), "fixed-list", "test")
					values = array.NewExtensionArrayWithStorage(typ, storage)
					storage.Release()
				}
			case "list", "extension list":
				b := array.NewListBuilder(mem, arrow.BinaryTypes.String)
				child := b.ValueBuilder().(*array.StringBuilder)
				b.Append(true)
				child.AppendValues([]string{strings.Repeat("a", 120), "b"}, nil)
				b.AppendNull()
				b.Append(true)
				child.Append("short")
				values = buildTestArray(b)
				if name == "extension list" {
					storage := values
					typ := extensions.NewOpaqueType(storage.DataType(), "list", "test")
					values = array.NewExtensionArrayWithStorage(typ, storage)
					storage.Release()
				}
			default:
				types := map[string]arrow.BinaryDataType{
					"string": arrow.BinaryTypes.String, "binary": arrow.BinaryTypes.Binary,
					"large string": arrow.BinaryTypes.LargeString, "large binary": arrow.BinaryTypes.LargeBinary,
				}
				b := array.NewBinaryBuilder(mem, types[name])
				b.Append([]byte(strings.Repeat("x", 120)))
				b.AppendNull()
				b.Append([]byte("short"))
				values = buildTestArray(b)
			}
			if strings.HasPrefix(name, "extension ") {
				child := values
				var err error
				values, err = array.NewStructArray([]arrow.Array{child}, []string{"child"})
				child.Release()
				requireNoError(t, err)
			}
			indices := array.NewInt32Builder(mem)
			for i := 0; i < 259; i++ {
				if i%7 == 0 {
					indices.AppendNull()
				} else {
					indices.Append(int32(i % 3))
				}
			}
			indexArray := buildTestArray(indices)
			schema, source, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int32, values, indexArray, true)
			defer source.Release()
			// Exercise an index array with a non-zero offset.
			batch := source.NewSlice(1, 258)
			defer batch.Release()
			estimateAndEncodeDictionary(t, p, batch, nil)
			hydrated, err := p.hydrateBatch(batch)
			requireNoError(t, err)
			defer hydrated.Release()
			actual := totalRecordBufferSize(hydrated, false)
			bound := dictionaryTypedExpansion(batch.Column(0).Data())
			if bound < actual {
				t.Fatalf("bound %d, hydrated buffers %d", bound, actual)
			}
			input := serializeRecords(t, schema, batch)
			expansion, err := preflightIPCExpansion(input, p.inputSchema)
			requireNoError(t, err)
			bound = saturatingProduct(expansion.rows, expansion.dictionaryPerRow)
			bound = saturatingSum(bound, saturatingProduct(bitmapBytes(expansion.rows), expansion.dictionaryBitmaps))
			bound = saturatingSum(bound, expansion.dictionaryOverhead)
			if bound < actual {
				t.Fatalf("IPC dictionary bound %d, hydrated buffers %d", bound, actual)
			}
			estimateAndEncodeDictionary(t, p, batch, input)
		})
	}
}

func TestDictionaryTypedAdmissionCommonShape(t *testing.T) {
	const rows, distinct = 100000, 1000
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	values := array.NewStringBuilder(mem)
	for i := 0; i < distinct; i++ {
		values.Append(fmt.Sprintf("%020d", i))
	}
	dictionary := buildTestArray(values)
	indices := array.NewInt32Builder(mem)
	for i := 0; i < rows; i++ {
		indices.Append(int32(i % distinct))
	}
	indexArray := buildTestArray(indices)
	schema, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int32, dictionary, indexArray, false)
	defer batch.Release()
	estimate, payload := estimateAndEncodeDictionary(t, p, batch, nil)
	if estimate < payload.RetainedSize() || estimate < 4<<20 || estimate > 8<<20 {
		t.Fatalf("estimate %d, retained %d; want an estimate between 4 and 8 MiB", estimate, payload.RetainedSize())
	}
	columnData := batch.Column(0).Data()
	if allocations := testing.AllocsPerRun(5, func() { _ = dictionaryTypedExpansion(columnData) }); allocations != 0 {
		t.Fatalf("binary dictionary scan made %v allocations", allocations)
	}
	for _, count := range []int64{2800, rows} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			part := batch.NewSlice(0, count)
			defer part.Release()
			input := serializeRecords(t, schema, part)
			estimate, payload := estimateAndEncodeDictionary(t, p, part, input)
			if estimate >= 64<<20 || estimate < payload.RetainedSize() {
				t.Fatalf("estimate %d, retained %d", estimate, payload.RetainedSize())
			}
		})
	}

	t.Run("struct", func(t *testing.T) {
		const structRows = 200_000
		mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
		defer mem.AssertSize(t, 0)
		valueType := arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.PrimitiveTypes.Int32},
			arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int64},
		)
		valuesBuilder := array.NewStructBuilder(mem, valueType)
		valuesBuilder.Append(true)
		valuesBuilder.FieldBuilder(0).(*array.Int32Builder).Append(1)
		valuesBuilder.FieldBuilder(1).(*array.Int64Builder).Append(2)
		values := buildTestArray(valuesBuilder)

		indicesBuilder := array.NewInt32Builder(mem)
		for range structRows {
			indicesBuilder.Append(0)
		}
		indices := buildTestArray(indicesBuilder)
		_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int32, values, indices, false)
		defer batch.Release()
		estimate, payload := estimateAndEncodeDictionary(t, p, batch, nil)
		if estimate < payload.RetainedSize() || estimate >= 8<<20 {
			t.Fatalf("struct estimate %d, retained %d; want an estimate below 8 MiB", estimate, payload.RetainedSize())
		}
	})
}

func TestOwnedBufferSizeUsesExtensionStorageLayout(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	storageBuilder := array.NewStringBuilder(mem)
	storageBuilder.Append("x")
	storageBuilder.Append(strings.Repeat("y", 1<<20))
	storage := buildTestArray(storageBuilder)
	defer storage.Release()
	extensionType := extensions.NewOpaqueType(arrow.BinaryTypes.String, "text", "test")
	doc := array.NewExtensionArrayWithStorage(extensionType, storage)
	defer doc.Release()
	values, err := array.NewStructArray([]arrow.Array{doc}, []string{"doc"})
	requireNoError(t, err)
	defer values.Release()

	got := arrayDataSize(values.Data(), rowWindow{offset: 0, length: 1}, make(map[*memory.Buffer]struct{}))
	if got != 10 {
		t.Fatalf("one-row struct size = %d, want 10 bytes", got)
	}
}

// A null row selects no list entry. Entry 0 is empty and entry 1, never
// selected, is large: the bound and the hydrated size stay small. Map and
// extension values cannot be hydrated here, so only their bound is checked.
func TestDictionaryNullListExpansion(t *testing.T) {
	appendLists := func(b array.ListLikeBuilder) {
		b.Append(true)
		b.Append(true)
		for range 100_000 {
			if mb, ok := b.(*array.MapBuilder); ok {
				mb.KeyBuilder().(*array.Int32Builder).Append(1)
				mb.ItemBuilder().(*array.Int32Builder).Append(1)
			} else {
				b.ValueBuilder().(*array.Int32Builder).Append(1)
			}
		}
	}
	for _, tc := range []struct {
		name    string
		hydrate bool
		build   func(memory.Allocator) arrow.Array
	}{
		{"list", true, func(mem memory.Allocator) arrow.Array {
			b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
			appendLists(b)
			return buildTestArray(b)
		}},
		{"large list", true, func(mem memory.Allocator) arrow.Array {
			b := array.NewLargeListBuilder(mem, arrow.PrimitiveTypes.Int32)
			appendLists(b)
			return buildTestArray(b)
		}},
		{"map", false, func(mem memory.Allocator) arrow.Array {
			b := array.NewMapBuilder(mem, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Int32, false)
			appendLists(b)
			return buildTestArray(b)
		}},
		{"extension list", false, func(mem memory.Allocator) arrow.Array {
			b := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
			appendLists(b)
			storage := buildTestArray(b)
			defer storage.Release()
			typ := extensions.NewOpaqueType(storage.DataType(), "lists", "test")
			return array.NewExtensionArrayWithStorage(typ, storage)
		}},
	} {
		for _, allNull := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/all null %v", tc.name, allNull), func(t *testing.T) {
				mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
				defer mem.AssertSize(t, 0)
				idx := array.NewInt8Builder(mem)
				for range 200 {
					idx.AppendNull()
					if !allNull {
						idx.Append(0)
					}
				}
				if !tc.hydrate {
					values, indices := tc.build(mem), buildTestArray(idx)
					defer values.Release()
					defer indices.Release()
					column := newDictionaryColumn(arrow.PrimitiveTypes.Int8, values, indices)
					defer column.Release()
					if bound := dictionaryTypedExpansion(column.Data()); bound < 0 || bound >= 1<<20 {
						t.Fatalf("bound = %d, want 0 <= bound < 1 MiB", bound)
					}
					return
				}
				_, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int8, tc.build(mem), buildTestArray(idx), true)
				defer batch.Release()
				estimate, payload := estimateAndEncodeDictionary(t, p, batch, nil)
				if payload.RetainedSize() > estimate || estimate >= 1<<20 {
					t.Fatalf("estimate %d, retained %d; want retained <= estimate < 1 MiB", estimate, payload.RetainedSize())
				}
			})
		}
	}
}

func TestDictionaryTypedExpansionUsesSelectedNestedEntries(t *testing.T) {
	const rows = 10_000
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	valueType := arrow.StructOf(arrow.Field{Name: "doc", Type: arrow.BinaryTypes.String})
	valuesBuilder := array.NewStructBuilder(mem, valueType)
	docs := valuesBuilder.FieldBuilder(0).(*array.StringBuilder)
	for range 9 {
		valuesBuilder.Append(true)
		docs.Append("x")
	}
	valuesBuilder.Append(true)
	docs.Append(strings.Repeat("y", 1<<20))
	values := buildTestArray(valuesBuilder)
	defer values.Release()

	indicesBuilder := array.NewInt32Builder(mem)
	for range rows {
		indicesBuilder.Append(0)
	}
	indices := buildTestArray(indicesBuilder)
	defer indices.Release()
	column := newDictionaryColumn(arrow.PrimitiveTypes.Int32, values, indices)
	defer column.Release()

	seen := make(map[*memory.Buffer]struct{})
	selected := dictionaryEntryBytes(values.Data(), rowWindow{offset: int64(values.Data().Offset()), length: 1}, seen)
	largest := dictionaryEntryBytes(values.Data(), rowWindow{offset: int64(values.Data().Offset()) + 9, length: 1}, seen)
	want := saturatingSum(saturatingProduct(rows, selected), saturatingProduct(bufferEntryCount(values.Data()), 32))
	var calls int
	sizer := func(values arrow.ArrayData, window rowWindow, seen map[*memory.Buffer]struct{}) int64 {
		calls++
		return dictionaryEntryBytes(values, window, seen)
	}
	got := dictionaryTypedExpansionWithSizer(column.Data(), sizer)
	if got != want || calls != 10 {
		t.Fatalf("expansion = %d, entry walks = %d, want %d and 10 walks", got, calls, want)
	}
	shortIndices := array.NewSlice(indices, 0, 4)
	defer shortIndices.Release()
	shortColumn := newDictionaryColumn(arrow.PrimitiveTypes.Int32, values, shortIndices)
	defer shortColumn.Release()
	calls = 0
	shortWant := saturatingSum(saturatingProduct(4, selected), saturatingProduct(bufferEntryCount(values.Data()), 32))
	if got := dictionaryTypedExpansionWithSizer(shortColumn.Data(), sizer); got != shortWant || calls != 14 {
		t.Fatalf("entries > rows: expansion = %d, entry walks = %d, want %d and 14 walks", got, calls, shortWant)
	}
	if got >= saturatingProduct(rows, largest) {
		t.Fatalf("expansion %d did not beat largest-entry bound %d", got, rows*largest)
	}
}

func TestDictionaryIPCAdmissionCommonShapes(t *testing.T) {
	const rows, distinct = 1_000_000, 100
	for _, name := range []string{"int64", "string"} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			var values arrow.Array
			if name == "int64" {
				b := array.NewInt64Builder(mem)
				for i := range distinct {
					b.Append(int64(i))
				}
				values = buildTestArray(b)
			} else {
				b := array.NewStringBuilder(mem)
				for i := range distinct {
					b.Append(fmt.Sprintf("%08d", i))
				}
				values = buildTestArray(b)
			}
			indices := array.NewInt32Builder(mem)
			for i := range rows {
				indices.Append(int32(i % distinct))
			}
			indexArray := buildTestArray(indices)
			schema, batch, p := newDictionaryRecord(t, mem, arrow.PrimitiveTypes.Int32, values, indexArray, false)
			defer batch.Release()
			typed, _ := estimateAndEncodeDictionary(t, p, batch, nil)
			for _, compressed := range []bool{false, true} {
				var options []ipc.Option
				if compressed {
					options = append(options, ipc.WithLZ4())
				}
				input := serializeRecordsWithOptions(t, schema, options, batch)
				estimate, payload := estimateAndEncodeDictionary(t, p, batch, input)
				t.Logf("%s lz4=%v: typed %d, IPC %d, retained %d", name, compressed, typed, estimate, payload.RetainedSize())
				if !(name == "string" && compressed) && estimate >= 2*typed {
					t.Fatalf("IPC estimate %d >= twice typed %d", estimate, typed)
				}
				if name == "string" && compressed && estimate < 2*typed {
					t.Fatal("compressed binary estimate must use the coarse bound")
				}
			}
		})
	}
}

func TestDictionaryStringExpansionUsesSelectedLengths(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	b := array.NewStringBuilder(mem)
	b.AppendValues([]string{"unused", "", strings.Repeat("x", 4096), "short"}, nil)
	all := buildTestArray(b)
	defer all.Release()
	values := array.NewSlice(all, 1, 4)
	defer values.Release()
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{0, 2, 1, 2}, []bool{true, true, true, false})
	indexArray := buildTestArray(indices)
	defer indexArray.Release()
	column := newDictionaryColumn(arrow.PrimitiveTypes.Int8, values, indexArray)
	defer column.Release()
	if got, want := dictionaryTypedExpansion(column.Data()), int64(1+5*4+5+4096); got != want {
		t.Fatalf("expansion = %d, want %d", got, want)
	}

	invalid := array.NewInt8Builder(mem)
	invalid.Append(-1)
	invalidArray := buildTestArray(invalid)
	defer invalidArray.Release()
	invalidColumn := newDictionaryColumn(arrow.PrimitiveTypes.Int8, values, invalidArray)
	defer invalidColumn.Release()
	if got := dictionaryTypedExpansion(invalidColumn.Data()); got != -1 {
		t.Fatalf("invalid index expansion = %d, want -1", got)
	}

	empty := array.NewStringBuilder(mem)
	empty.Append("")
	emptyValues := buildTestArray(empty)
	defer emptyValues.Release()
	emptyColumn := newDictionaryColumn(arrow.PrimitiveTypes.Int8, emptyValues, indexArray)
	defer emptyColumn.Release()
	// Only the first index is in range; the rest must still be checked.
	if got := dictionaryTypedExpansion(emptyColumn.Data()); got != -1 {
		t.Fatalf("out-of-range empty value expansion = %d, want -1", got)
	}
	oneIndex := array.NewSlice(indexArray, 0, 1)
	defer oneIndex.Release()
	emptyColumn = newDictionaryColumn(arrow.PrimitiveTypes.Int8, emptyValues, oneIndex)
	defer emptyColumn.Release()
	if got, want := dictionaryTypedExpansion(emptyColumn.Data()), int64(1+2*4); got != want {
		t.Fatalf("empty value expansion = %d, want %d", got, want)
	}
}
