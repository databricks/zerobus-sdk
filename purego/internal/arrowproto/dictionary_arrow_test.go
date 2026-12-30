//go:build zerobus_arrow

package arrowproto

import (
	"encoding/binary"
	"fmt"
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
	if err != nil {
		t.Fatal(err)
	}
	if estimate < payload.RetainedSize() {
		t.Fatalf("estimate %d < retained %d", estimate, payload.RetainedSize())
	}
	return estimate, payload
}

func TestWrappedDictionaryHydratesAndReserves(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	schema, original := dictionaryBatch(t, mem, 1024, 1, 1024)
	defer original.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{wrappedDictionary{original.Column(0)}}, original.NumRows())
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	estimateAndEncodeDictionary(t, p, batch, nil)
}

func TestDictionaryUnsupportedValueTypeIsRejected(t *testing.T) {
	union := arrow.SparseUnionOf([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0})
	dict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: union}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dict}}, nil)
	_, err := New(schema, Options{})
	assertInvalidIPC(t, err, "arrow protocol: dictionary value type sparse_union<v: type=int32=0> is not supported by Flight hydration")
}

func TestDictionaryExtensionAndWidePrimitivesRejected(t *testing.T) {
	wide := arrow.FixedWidthTypes.MonthDayNanoInterval
	tests := []struct {
		name string
		typ  arrow.DataType
		want string
	}{
		{"extension", extensions.NewOpaqueType(arrow.BinaryTypes.String, "text", "test"), "arrow protocol: dictionary extension values are not supported by Flight hydration"},
		{"null", arrow.Null, "arrow protocol: dictionary value type null is not supported by Flight hydration"},
		{"wide", wide, "arrow protocol: dictionary value type month_day_nano_interval is not supported by Flight hydration"},
		{"wide list child", arrow.ListOf(wide), "arrow protocol: dictionary value type list<item: month_day_nano_interval, nullable> is not supported by Flight hydration"},
		{"wide struct child", arrow.StructOf(arrow.Field{Name: "c", Type: wide}), "arrow protocol: dictionary value type struct<c: month_day_nano_interval> is not supported by Flight hydration"},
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
	if err != nil {
		t.Fatal(err)
	}
	header, err := ipcMessageHeader(message)
	if err != nil {
		t.Fatal(err)
	}
	dictionary, err := ipcDictionaryRecordBatch(header)
	if err != nil {
		t.Fatal(err)
	}
	bodyLength, ok := ipcInt64Field(message, messageBodyLengthSlot)
	if !ok {
		t.Fatal("missing body length")
	}
	body := input[position+8+metadataLength : position+8+metadataLength+int(bodyLength)]
	flipBuffer(dictionary, body, 1)
	_, record, body := ipcBatchParts(t, input)
	flipBuffer(record, body, 1)

	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	expansion, err := preflightIPCExpansion(input, p.inputSchema)
	if err != nil {
		t.Fatal(err)
	}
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
	dictionary := values.NewArray()
	values.Release()
	defer dictionary.Release()
	indices := array.NewInt32Builder(mem)
	indices.AppendValues([]int32{0, 1}, nil)
	indexArray := indices.NewArray()
	indices.Release()
	defer indexArray.Release()
	typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	column := array.NewDictionaryArray(typ, indexArray, dictionary)
	defer column.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ}}, nil)
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 2)
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	estimate, typed := estimateAndEncodeDictionary(t, p, batch, nil)
	if estimate >= 1<<20 {
		t.Fatalf("typed estimate %d, retained %d", estimate, typed.RetainedSize())
	}
	t.Logf("typed before %d, after %d, retained %d", estimate+2*(totalRecordBufferSize(batch, false)-totalRecordBufferSize(batch, true)), estimate, typed.RetainedSize())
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
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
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
			got, err := p.decodeCanonicalIPC(suffix.IPCBytes())
			if err != nil {
				t.Fatal(err)
			}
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
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType, Nullable: true}}, nil)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	dictionary := values.NewArray()
	values.Release()
	indices := array.NewInt8Builder(mem)
	indices.Append(2)
	indexArray := indices.NewArray()
	indices.Release()
	column := array.NewDictionaryArray(dictType, indexArray, dictionary)
	indexArray.Release()
	dictionary.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	column.Release()
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.EstimateRecordBatchRetainedSize(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
	_, err = p.EncodeRecordBatch(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: RecordBatch is invalid:", "out of bounds index")
	_, err = p.EncodeIPC(serializeRecords(t, schema, batch))
	assertInvalidIPCContains(t, err, "arrow protocol: IPC RecordBatch is invalid:", "out of bounds index")
}

func TestDictionaryListValuesHydrate(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	listType := arrow.ListOf(arrow.PrimitiveTypes.Int32)
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: listType}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType, Nullable: true}}, nil)
	lists := array.NewListBuilder(mem, arrow.PrimitiveTypes.Int32)
	values := lists.ValueBuilder().(*array.Int32Builder)
	lists.Append(true)
	values.AppendValues([]int32{1, 2}, nil)
	lists.Append(true)
	values.Append(3)
	dictionary := lists.NewArray()
	lists.Release()
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{1, 0, 0}, []bool{true, false, true})
	indexArray := indices.NewArray()
	indices.Release()
	column := array.NewDictionaryArray(dictType, indexArray, dictionary)
	indexArray.Release()
	dictionary.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 3)
	column.Release()
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	_, payload := estimateAndEncodeDictionary(t, p, batch, nil)
	decoded, err := p.decodeCanonicalIPC(payload.IPCBytes())
	if err != nil {
		t.Fatal(err)
	}
	defer decoded.Release()
	got := decoded.Column(0).(*array.List)
	firstStart, firstEnd := got.ValueOffsets(0)
	lastStart, lastEnd := got.ValueOffsets(2)
	gotValues := got.ListValues().(*array.Int32)
	if !got.IsNull(1) || firstEnd-firstStart != 1 || lastEnd-lastStart != 2 ||
		gotValues.Value(int(firstStart)) != 3 || gotValues.Value(int(lastStart)) != 1 || gotValues.Value(int(lastStart+1)) != 2 {
		t.Fatalf("hydrated list values = %v", got)
	}
}

func TestDictionaryHydrationWithNullDictionaryValues(t *testing.T) {
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType, Nullable: true}}, nil)
	values := array.NewStringBuilder(mem)
	values.Append("valid")
	values.AppendNull()
	dictionary := values.NewArray()
	values.Release()
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{0, 1, 0}, []bool{true, true, false})
	indexArray := indices.NewArray()
	indices.Release()
	column := array.NewDictionaryArray(dictType, indexArray, dictionary)
	indexArray.Release()
	dictionary.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 3)
	column.Release()
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := p.decodeCanonicalIPC(payload.IPCBytes())
	if err != nil {
		t.Fatal(err)
	}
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
		if err := text.AppendString(value); err != nil {
			t.Fatal(err)
		}
	}
	number := array.NewBuilder(mem, intType).(*array.Int32DictionaryBuilder)
	for _, value := range []int32{7, 8, 7} {
		if err := number.Append(value); err != nil {
			t.Fatal(err)
		}
	}
	columns := []arrow.Array{ids.NewArray(), text.NewArray(), number.NewArray()}
	ids.Release()
	text.Release()
	number.Release()
	batch := array.NewRecordBatch(schema, columns, 3)
	for _, column := range columns {
		column.Release()
	}
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	input := serializeRecords(t, schema, batch)
	for _, method := range []string{"typed", "ipc"} {
		t.Run(method, func(t *testing.T) {
			data := input
			if method == "typed" {
				data = nil
			}
			_, payload := estimateAndEncodeDictionary(t, p, batch, data)
			decoded, err := p.decodeCanonicalIPC(payload.IPCBytes())
			if err != nil {
				t.Fatal(err)
			}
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
	if err := builder.AppendString("one"); err != nil {
		t.Fatal(err)
	}
	builder.AppendNull()
	if err := builder.AppendString("two"); err != nil {
		t.Fatal(err)
	}
	if err := builder.AppendString("one"); err != nil {
		t.Fatal(err)
	}
	column := builder.NewArray()
	builder.Release()
	metadata := arrow.NewMetadata([]string{"source"}, []string{"test"})
	batch := array.NewRecordBatchWithMetadata(schema, []arrow.Array{column}, 4, metadata)
	column.Release()
	defer batch.Release()
	protocol, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	hydrated, err := protocol.hydrateBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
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
			if err != nil {
				t.Fatal(err)
			}
			defer reader.Release()
			if !arrow.TypeEqual(reader.Schema().Field(0).Type, arrow.BinaryTypes.String) {
				t.Fatalf("wire type = %v, want string", reader.Schema().Field(0).Type)
			}
			if !reader.Next() {
				t.Fatalf("read batch: %v", reader.Err())
			}
			values := reader.RecordBatch().Column(0).(*array.String)
			if values.Len() != 4 || values.Value(0) != "one" || !values.IsNull(1) || values.Value(2) != "two" || values.Value(3) != "one" {
				t.Fatalf("hydrated values = %v", values)
			}
			if reader.Next() || reader.Err() != nil {
				t.Fatalf("finish reader: %v", reader.Err())
			}
		})
	}
}

func TestDictionaryTypedAdmissionBoundsHydration(t *testing.T) {
	for _, name := range []string{"int64", "bool", "string", "binary", "large string", "large binary", "list", "fixed list", "extension list", "extension fixed list"} {
		t.Run(name, func(t *testing.T) {
			mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
			defer mem.AssertSize(t, 0)
			var values arrow.Array
			switch name {
			case "int64":
				b := array.NewInt64Builder(mem)
				b.AppendValues([]int64{1, 2, 3}, []bool{true, false, true})
				values = b.NewArray()
				b.Release()
			case "bool":
				b := array.NewBooleanBuilder(mem)
				b.AppendValues([]bool{true, false, true}, []bool{true, false, true})
				values = b.NewArray()
				b.Release()
			case "fixed list", "extension fixed list":
				b := array.NewFixedSizeListBuilder(mem, 200, arrow.BinaryTypes.String)
				child := b.ValueBuilder().(*array.StringBuilder)
				for j := 0; j < 3; j++ {
					b.Append(true)
					for i := 0; i < 200; i++ {
						child.Append("x")
					}
				}
				values = b.NewArray()
				b.Release()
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
				values = b.NewArray()
				b.Release()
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
				values = b.NewArray()
				b.Release()
			}
			if strings.HasPrefix(name, "extension ") {
				child := values
				var err error
				values, err = array.NewStructArray([]arrow.Array{child}, []string{"child"})
				child.Release()
				if err != nil {
					t.Fatal(err)
				}
			}
			defer values.Release()
			indices := array.NewInt32Builder(mem)
			for i := 0; i < 259; i++ {
				if i%7 == 0 {
					indices.AppendNull()
				} else {
					indices.Append(int32(i % 3))
				}
			}
			indexArray := indices.NewArray()
			indices.Release()
			defer indexArray.Release()
			dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: values.DataType()}
			column := array.NewDictionaryArray(dictType, indexArray, values)
			defer column.Release()
			// Exercise an index array with a non-zero offset.
			slice := array.NewSlice(column, 1, 258)
			defer slice.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType, Nullable: true}}, nil)
			batch := array.NewRecordBatch(schema, []arrow.Array{slice}, 257)
			defer batch.Release()
			p, err := New(schema, Options{Allocator: mem})
			if err != nil {
				t.Fatal(err)
			}
			estimate, err := p.EstimateRecordBatchRetainedSize(batch)
			if err != nil {
				t.Fatal(err)
			}
			hydrated, err := p.hydrateBatch(batch)
			if err != nil {
				t.Fatal(err)
			}
			defer hydrated.Release()
			actual := totalRecordBufferSize(hydrated, false)
			bound := dictionaryTypedExpansion(slice.Data())
			if bound < actual {
				t.Fatalf("bound %d, hydrated buffers %d", bound, actual)
			}
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil {
				t.Fatal(err)
			}
			if estimate < payload.RetainedSize() {
				t.Fatalf("estimate %d, retained %d", estimate, payload.RetainedSize())
			}
			input := serializeRecords(t, schema, batch)
			expansion, err := preflightIPCExpansion(input, p.inputSchema)
			if err != nil {
				t.Fatal(err)
			}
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
	dictionary := values.NewArray()
	values.Release()
	defer dictionary.Release()
	indices := array.NewInt32Builder(mem)
	for i := 0; i < rows; i++ {
		indices.Append(int32(i % distinct))
	}
	indexArray := indices.NewArray()
	indices.Release()
	defer indexArray.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	column := array.NewDictionaryArray(dictType, indexArray, dictionary)
	defer column.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType}}, nil)
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	defer batch.Release()
	p, err := New(schema, Options{Allocator: mem})
	if err != nil {
		t.Fatal(err)
	}
	estimate, err := p.EstimateRecordBatchRetainedSize(batch)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if estimate < payload.RetainedSize() || estimate < 4<<20 || estimate > 8<<20 {
		t.Fatalf("estimate %d, retained %d; want an estimate between 4 and 8 MiB", estimate, payload.RetainedSize())
	}
	if allocations := testing.AllocsPerRun(5, func() { _ = dictionaryTypedExpansion(column.Data()) }); allocations != 0 {
		t.Fatalf("binary dictionary scan made %v allocations", allocations)
	}
	for _, count := range []int64{2800, rows} {
		t.Run(fmt.Sprint(count), func(t *testing.T) {
			part := batch.NewSlice(0, count)
			defer part.Release()
			input := serializeRecords(t, schema, part)
			estimate, err := p.EstimateIPCRetainedSize(input)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := p.EncodeIPC(input)
			if err != nil {
				t.Fatal(err)
			}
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
		values := valuesBuilder.NewArray()
		valuesBuilder.Release()
		defer values.Release()

		indicesBuilder := array.NewInt32Builder(mem)
		for range structRows {
			indicesBuilder.Append(0)
		}
		indices := indicesBuilder.NewArray()
		indicesBuilder.Release()
		defer indices.Release()
		dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
		column := array.NewDictionaryArray(dictType, indices, values)
		defer column.Release()
		schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictType}}, nil)
		batch := array.NewRecordBatch(schema, []arrow.Array{column}, structRows)
		defer batch.Release()
		p, err := New(schema, Options{Allocator: mem})
		if err != nil {
			t.Fatal(err)
		}
		estimate, err := p.EstimateRecordBatchRetainedSize(batch)
		if err != nil {
			t.Fatal(err)
		}
		payload, err := p.EncodeRecordBatch(batch)
		if err != nil {
			t.Fatal(err)
		}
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
	storage := storageBuilder.NewArray()
	storageBuilder.Release()
	defer storage.Release()
	extensionType := extensions.NewOpaqueType(arrow.BinaryTypes.String, "text", "test")
	doc := array.NewExtensionArrayWithStorage(extensionType, storage)
	defer doc.Release()
	values, err := array.NewStructArray(
		[]arrow.Array{doc}, []string{"doc"},
	)
	if err != nil {
		t.Fatal(err)
	}
	defer values.Release()

	got := arrayDataSize(values.Data(), rowWindow{offset: 0, length: 1}, make(map[*memory.Buffer]struct{}))
	if got != 10 {
		t.Fatalf("one-row struct size = %d, want 10 bytes", got)
	}
}

func TestDictionaryTypedExpansionUsesSelectedNestedEntries(t *testing.T) {
	const rows = 100
	mem := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer mem.AssertSize(t, 0)
	valueType := arrow.StructOf(arrow.Field{Name: "doc", Type: arrow.BinaryTypes.String})
	valuesBuilder := array.NewStructBuilder(mem, valueType)
	docs := valuesBuilder.FieldBuilder(0).(*array.StringBuilder)
	valuesBuilder.Append(true)
	docs.Append("x")
	valuesBuilder.Append(true)
	docs.Append(strings.Repeat("y", 1<<20))
	values := valuesBuilder.NewArray()
	valuesBuilder.Release()
	defer values.Release()

	indicesBuilder := array.NewInt32Builder(mem)
	for range rows {
		indicesBuilder.Append(0)
	}
	indices := indicesBuilder.NewArray()
	indicesBuilder.Release()
	defer indices.Release()
	dictType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: valueType}
	column := array.NewDictionaryArray(dictType, indices, values)
	defer column.Release()

	seen := make(map[*memory.Buffer]struct{})
	selected := dictionaryEntryBytes(
		values.Data(), rowWindow{offset: int64(values.Data().Offset()), length: 1}, seen,
	)
	largest := dictionaryEntryBytes(
		values.Data(), rowWindow{offset: int64(values.Data().Offset()) + 1, length: 1}, seen,
	)
	want := saturatingSum(
		saturatingProduct(rows, selected),
		saturatingProduct(bufferEntryCount(values.Data()), 32),
	)
	got := dictionaryTypedExpansion(column.Data())
	if got != want {
		t.Fatalf("expansion = %d, want selected-entry bound %d", got, want)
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
				values = b.NewArray()
				b.Release()
			} else {
				b := array.NewStringBuilder(mem)
				for i := range distinct {
					b.Append(fmt.Sprintf("%08d", i))
				}
				values = b.NewArray()
				b.Release()
			}
			defer values.Release()
			indices := array.NewInt32Builder(mem)
			for i := range rows {
				indices.Append(int32(i % distinct))
			}
			indexArray := indices.NewArray()
			indices.Release()
			defer indexArray.Release()
			typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: values.DataType()}
			column := array.NewDictionaryArray(typ, indexArray, values)
			defer column.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: typ}}, nil)
			batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
			defer batch.Release()
			p, err := New(schema, Options{Allocator: mem})
			if err != nil {
				t.Fatal(err)
			}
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
	all := b.NewArray()
	b.Release()
	defer all.Release()
	values := array.NewSlice(all, 1, 4)
	defer values.Release()
	indices := array.NewInt8Builder(mem)
	indices.AppendValues([]int8{0, 2, 1, 2}, []bool{true, true, true, false})
	indexArray := indices.NewArray()
	indices.Release()
	defer indexArray.Release()
	typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	column := array.NewDictionaryArray(typ, indexArray, values)
	defer column.Release()
	if got, want := dictionaryTypedExpansion(column.Data()), int64(1+5*4+5+4096); got != want {
		t.Fatalf("expansion = %d, want %d", got, want)
	}

	invalid := array.NewInt8Builder(mem)
	invalid.Append(-1)
	invalidArray := invalid.NewArray()
	invalid.Release()
	defer invalidArray.Release()
	invalidColumn := array.NewDictionaryArray(typ, invalidArray, values)
	defer invalidColumn.Release()
	if got := dictionaryTypedExpansion(invalidColumn.Data()); got != -1 {
		t.Fatalf("invalid index expansion = %d, want -1", got)
	}

	empty := array.NewStringBuilder(mem)
	empty.Append("")
	emptyValues := empty.NewArray()
	empty.Release()
	defer emptyValues.Release()
	emptyColumn := array.NewDictionaryArray(typ, indexArray, emptyValues)
	defer emptyColumn.Release()
	// Only the first index is in range; the rest must still be checked.
	if got := dictionaryTypedExpansion(emptyColumn.Data()); got != -1 {
		t.Fatalf("out-of-range empty value expansion = %d, want -1", got)
	}
	oneIndex := array.NewSlice(indexArray, 0, 1)
	defer oneIndex.Release()
	emptyColumn = array.NewDictionaryArray(typ, oneIndex, emptyValues)
	defer emptyColumn.Release()
	if got, want := dictionaryTypedExpansion(emptyColumn.Data()), int64(1+2*4); got != want {
		t.Fatalf("empty value expansion = %d, want %d", got, want)
	}
}
