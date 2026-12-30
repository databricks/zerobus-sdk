//go:build zerobus_arrow

package arrowproto

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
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
