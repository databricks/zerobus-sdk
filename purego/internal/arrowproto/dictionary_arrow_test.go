//go:build zerobus_arrow

package arrowproto

import (
	"fmt"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

type wrappedDictionary struct{ arrow.Array }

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
	estimate, err := p.EstimateRecordBatchRetainedSize(batch)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if estimate < payload.RetainedSize() {
		t.Fatalf("estimate = %d, retained = %d", estimate, payload.RetainedSize())
	}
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
			var estimate int64
			var payload *Payload
			var err error
			if method == "typed" {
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
	_, err = p.EncodeRecordBatch(batch)
	assertInvalidIPC(t, err, "arrow protocol: RecordBatch is invalid: column 0 (value): dictionary indices: contains out of bounds index: min: 2, max: 2")
	_, err = p.EncodeIPC(serializeRecords(t, schema, batch))
	assertInvalidIPC(t, err, "arrow protocol: IPC RecordBatch is invalid: column 0 (value): dictionary indices: contains out of bounds index: min: 2, max: 2")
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
	estimate, err := p.EstimateRecordBatchRetainedSize(batch)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if estimate < payload.RetainedSize() {
		t.Fatalf("estimate = %d, retained = %d", estimate, payload.RetainedSize())
	}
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
			var payload *Payload
			var estimate int64
			var err error
			if test.input == nil {
				estimate, err = protocol.EstimateRecordBatchRetainedSize(batch)
				if err != nil {
					t.Fatal(err)
				}
				payload, err = protocol.EncodeRecordBatch(batch)
			} else {
				estimate, err = protocol.EstimateIPCRetainedSize(test.input)
				if err != nil {
					t.Fatal(err)
				}
				payload, err = protocol.EncodeIPC(test.input)
			}
			if err != nil {
				t.Fatalf("encode: %v", err)
			}
			if estimate < payload.RetainedSize() {
				t.Fatalf("estimate %d < retained %d", estimate, payload.RetainedSize())
			}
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
			actual := totalRecordBufferSize(hydrated)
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
	var bytes int64
	for _, buffer := range dictionary.Data().Buffers() {
		if buffer != nil {
			bytes += int64(buffer.Len())
		}
	}
	oldInput := totalRecordBufferSize(batch) + dictionaryExpansionBound(rows, bytes, bufferEntryCount(dictionary.Data())) + recordBatchBufferEntries(batch)*uncompressedBufferEntryBytes
	t.Logf("previous estimate = %d, new estimate = %d, retained = %d", p.admissionEstimate(oldInput), estimate, payload.RetainedSize())
	if allocations := testing.AllocsPerRun(5, func() { _ = dictionaryTypedExpansion(column.Data()) }); allocations != 0 {
		t.Fatalf("binary dictionary scan made %v allocations", allocations)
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
	if got := dictionaryTypedExpansion(invalidColumn.Data()); got != math.MaxInt64 {
		t.Fatalf("invalid index expansion = %d, want MaxInt64", got)
	}

	empty := array.NewStringBuilder(mem)
	empty.Append("")
	emptyValues := empty.NewArray()
	empty.Release()
	defer emptyValues.Release()
	emptyColumn := array.NewDictionaryArray(typ, indexArray, emptyValues)
	defer emptyColumn.Release()
	// Only the first index is in range; the rest must still be checked.
	if got := dictionaryTypedExpansion(emptyColumn.Data()); got != math.MaxInt64 {
		t.Fatalf("out-of-range empty value expansion = %d, want MaxInt64", got)
	}
	oneIndex := array.NewSlice(indexArray, 0, 1)
	defer oneIndex.Release()
	emptyColumn = array.NewDictionaryArray(typ, oneIndex, emptyValues)
	defer emptyColumn.Release()
	if got, want := dictionaryTypedExpansion(emptyColumn.Data()), int64(1+2*4); got != want {
		t.Fatalf("empty value expansion = %d, want %d", got, want)
	}
}

func TestDictionaryExpansionSaturates(t *testing.T) {
	if saturatingProduct(math.MaxInt64, 2) != math.MaxInt64 ||
		saturatingSum(math.MaxInt64, 1) != math.MaxInt64 {
		t.Fatal("dictionary size arithmetic did not saturate")
	}
}
