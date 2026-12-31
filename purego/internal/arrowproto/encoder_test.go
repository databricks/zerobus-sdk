package arrowproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/extensions"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	flatbuffers "github.com/google/flatbuffers/go"
)

func idSchema(metadata *arrow.Metadata) *arrow.Schema {
	return arrow.NewSchema([]arrow.Field{{
		Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
	}}, metadata)
}

func idBatch(
	t *testing.T,
	allocator memory.Allocator,
	schema *arrow.Schema,
	values []int32,
) arrow.RecordBatch {
	t.Helper()
	builder := array.NewInt32Builder(allocator)
	builder.AppendValues(values, nil)
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(len(values)))
	column.Release()
	return record
}

func binaryBatch(
	t *testing.T,
	allocator memory.Allocator,
	rows int,
	valueBytes int,
) (*arrow.Schema, arrow.RecordBatch) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false},
		{Name: "value", Type: arrow.BinaryTypes.String, Nullable: false},
	}, nil)
	idBuilder := array.NewInt32Builder(allocator)
	valueBuilder := array.NewStringBuilder(allocator)
	value := strings.Repeat("x", valueBytes)
	for i := range rows {
		idBuilder.Append(int32(i))
		valueBuilder.Append(value)
	}
	ids := idBuilder.NewArray()
	values := valueBuilder.NewArray()
	idBuilder.Release()
	valueBuilder.Release()
	record := array.NewRecordBatch(
		schema,
		[]arrow.Array{ids, values},
		int64(rows),
	)
	ids.Release()
	values.Release()
	return schema, record
}

func listBatch(
	t *testing.T,
	allocator memory.Allocator,
	rows int,
	valuesPerRow int,
) (*arrow.Schema, arrow.RecordBatch) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value",
		Type: arrow.ListOf(arrow.PrimitiveTypes.Int64),
	}}, nil)
	builder := array.NewListBuilder(allocator, arrow.PrimitiveTypes.Int64)
	values, ok := builder.ValueBuilder().(*array.Int64Builder)
	if !ok {
		t.Fatalf("list value builder = %T, want *array.Int64Builder",
			builder.ValueBuilder())
	}
	for i := range rows {
		builder.Append(true)
		for j := range valuesPerRow {
			values.Append(int64(i*valuesPerRow + j))
		}
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	column.Release()
	return schema, record
}

// structBatch builds one struct column whose string field holds valueBytes(row)
// bytes, so a slice's cost is dominated by a nested variable-width child.
func structBatch(
	t *testing.T,
	allocator memory.Allocator,
	rows int,
	valueBytes func(row int) int,
) (*arrow.Schema, arrow.RecordBatch) {
	t.Helper()
	structType := arrow.StructOf(
		arrow.Field{Name: "id", Type: arrow.PrimitiveTypes.Int64},
		arrow.Field{Name: "value", Type: arrow.BinaryTypes.String},
	)
	schema := arrow.NewSchema(
		[]arrow.Field{{Name: "entry", Type: structType}},
		nil,
	)
	builder := array.NewStructBuilder(allocator, structType)
	ids, ok := builder.FieldBuilder(0).(*array.Int64Builder)
	if !ok {
		t.Fatalf("field 0 builder = %T, want *array.Int64Builder",
			builder.FieldBuilder(0))
	}
	values, ok := builder.FieldBuilder(1).(*array.StringBuilder)
	if !ok {
		t.Fatalf("field 1 builder = %T, want *array.StringBuilder",
			builder.FieldBuilder(1))
	}
	for i := range rows {
		builder.Append(true)
		ids.Append(int64(i))
		values.Append(strings.Repeat("x", valueBytes(i)))
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	column.Release()
	return schema, record
}

func dictionaryBatch(
	t *testing.T,
	allocator memory.Allocator,
	rows int,
	distinct int,
	valueBytes int,
) (*arrow.Schema, arrow.RecordBatch) {
	t.Helper()
	dictionaryType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int32,
		ValueType: arrow.BinaryTypes.String,
	}
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: dictionaryType, Nullable: false,
	}}, nil)
	builder, ok := array.NewBuilder(allocator, dictionaryType).(*array.BinaryDictionaryBuilder)
	if !ok {
		t.Fatalf("dictionary builder = %T, want *array.BinaryDictionaryBuilder", builder)
	}
	const alphabet = "abcdefghijklmnopqrstuvwxyz" +
		"ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789+/"
	if distinct > len(alphabet) {
		t.Fatalf("distinct = %d, want at most %d", distinct, len(alphabet))
	}
	for i := range rows {
		letter := alphabet[i%distinct : i%distinct+1]
		if err := builder.AppendString(strings.Repeat(letter, valueBytes)); err != nil {
			t.Fatalf("append dictionary value: %v", err)
		}
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	column.Release()
	return schema, record
}

func serializeRecords(
	t *testing.T,
	schema *arrow.Schema,
	records ...arrow.RecordBatch,
) []byte {
	return serializeRecordsWithOptions(t, schema, nil, records...)
}

func serializeRecordsWithOptions(
	t *testing.T,
	schema *arrow.Schema,
	options []ipc.Option,
	records ...arrow.RecordBatch,
) []byte {
	t.Helper()
	var output bytes.Buffer
	writerOptions := append([]ipc.Option{ipc.WithSchema(schema)}, options...)
	writer := ipc.NewWriter(&output, writerOptions...)
	for _, record := range records {
		if err := writer.Write(record); err != nil {
			t.Fatalf("write IPC record: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close IPC writer: %v", err)
	}
	return bytes.Clone(output.Bytes())
}

func stringIPC(
	t *testing.T,
	allocator memory.Allocator,
	values []*string,
) (*arrow.Schema, arrow.RecordBatch, []byte) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.String,
	}}, nil)
	builder := array.NewStringBuilder(allocator)
	for _, value := range values {
		if value == nil {
			builder.AppendNull()
		} else {
			builder.Append(*value)
		}
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(len(values)))
	column.Release()
	return schema, record, serializeRecords(t, schema, record)
}

func ipcBatchParts(
	t *testing.T,
	data []byte,
) (flatbuffers.Table, flatbuffers.Table, []byte) {
	t.Helper()
	position := int64(0)
	take := func(what string, count int64) []byte {
		t.Helper()
		part, next, err := takeIPCBytes(data, position, count)
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
		position = next
		return part
	}
	for position < int64(len(data)) {
		indicator := binary.LittleEndian.Uint32(take("read IPC message marker", 4))
		if indicator == 0 {
			break
		}
		metadataLength := indicator
		if indicator == ipcContinuationToken {
			metadataLength = binary.LittleEndian.Uint32(take("read IPC metadata length", 4))
			if metadataLength == 0 {
				break
			}
		}
		message, err := ipcRootTable(take("read IPC metadata", int64(metadataLength)))
		if err != nil {
			t.Fatalf("read IPC message table: %v", err)
		}
		headerTypePosition, present, err := ipcTableField(message, messageHeaderTypeSlot, 1)
		if err != nil || !present {
			t.Fatalf("read IPC header type: present=%t err=%v", present, err)
		}
		bodyLengthPosition, present, err := ipcTableField(message, messageBodyLengthSlot, 8)
		if err != nil {
			t.Fatalf("read IPC body length: %v", err)
		}
		var bodyLength int64
		if present {
			bodyLength = int64(binary.LittleEndian.Uint64(
				message.Bytes[bodyLengthPosition : bodyLengthPosition+8],
			))
		}
		body := take("read IPC body", bodyLength)
		if message.Bytes[headerTypePosition] == ipcHeaderRecordBatch {
			recordBatch, err := ipcMessageHeader(message)
			if err != nil {
				t.Fatalf("read RecordBatch header: %v", err)
			}
			return message, recordBatch, body
		}
	}
	t.Fatal("IPC stream has no RecordBatch message")
	return flatbuffers.Table{}, flatbuffers.Table{}, nil
}

func ipcTestVTablePosition(t *testing.T, table flatbuffers.Table) uint64 {
	t.Helper()
	if uint64(table.Pos)+4 > uint64(len(table.Bytes)) {
		t.Fatal("IPC table position exceeds metadata")
	}
	delta := int64(int32(binary.LittleEndian.Uint32(
		table.Bytes[table.Pos : uint64(table.Pos)+4],
	)))
	position := int64(table.Pos) - delta
	if position < 0 || position+4 > int64(len(table.Bytes)) {
		t.Fatalf("IPC vtable position %d is invalid", position)
	}
	return uint64(position)
}

func ipcTestVector(t *testing.T, table flatbuffers.Table, slot uint64) (uint64, uint64) {
	t.Helper()
	field, present, err := ipcTableField(table, slot, 4)
	if err != nil || !present {
		t.Fatalf("read IPC vector field: present=%t err=%v", present, err)
	}
	vector := field + uint64(binary.LittleEndian.Uint32(
		table.Bytes[field:field+4],
	))
	if vector+4 > uint64(len(table.Bytes)) {
		t.Fatal("IPC vector exceeds metadata")
	}
	length := uint64(binary.LittleEndian.Uint32(table.Bytes[vector : vector+4]))
	return vector + 4, length
}

func readIDs(t *testing.T, data []byte) []int32 {
	t.Helper()
	reader, err := ipc.NewReader(bytes.NewReader(data))
	if err != nil {
		t.Fatalf("new IPC reader: %v", err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("read IPC record: %v", reader.Err())
	}
	column, ok := reader.RecordBatch().Column(0).(*array.Int32)
	if !ok {
		t.Fatalf("first column type = %T, want *array.Int32", reader.RecordBatch().Column(0))
	}
	values := append([]int32(nil), column.Int32Values()...)
	if reader.Next() {
		t.Fatal("decoded IPC contains more than one record")
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("finish IPC reader: %v", err)
	}
	return values
}

func assertPayloadMatchesRecord(
	t *testing.T,
	protocol *Protocol,
	payload *Payload,
	want arrow.RecordBatch,
) {
	t.Helper()
	got, err := protocol.decodeIPC(payload.IPCBytes())
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	defer got.Release()
	if !exactSchemaEqual(got.Schema(), want.Schema()) {
		t.Fatalf("payload schema = %v, want %v", got.Schema(), want.Schema())
	}
	if got.NumRows() != want.NumRows() {
		t.Fatalf("payload rows = %d, want %d", got.NumRows(), want.NumRows())
	}
	if payload.UnitCount() != uint64(want.NumRows()) {
		t.Fatalf("UnitCount = %d, want %d", payload.UnitCount(), want.NumRows())
	}
	if !array.RecordEqual(got, want) {
		t.Fatal("payload values differ from the input RecordBatch")
	}
}

func equalInt32(left, right []int32) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

func assertInvalidIPC(t *testing.T, err error, want string) {
	t.Helper()
	assertInvalidIPCPrefix(t, err, "arrow protocol:")
	if got := err.Error(); got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

func assertInvalidIPCContains(t *testing.T, err error, prefix, part string) {
	t.Helper()
	assertInvalidIPCPrefix(t, err, prefix)
	if !strings.Contains(err.Error(), part) {
		t.Fatalf("error = %q, want %q", err, part)
	}
}

func assertInvalidIPCPrefix(t *testing.T, err error, wantPrefix string) {
	t.Helper()
	if err == nil {
		t.Fatal("invalid IPC input was accepted")
	}
	if !strings.HasPrefix(err.Error(), wantPrefix) {
		t.Fatalf("error = %q, want prefix %q", err, wantPrefix)
	}
	var classified interface{ IsRetryable() bool }
	if !errors.As(err, &classified) || classified.IsRetryable() {
		t.Fatalf("error %T is not classified as non-retryable input", err)
	}
}

// newProtocol builds a protocol and fails the test when New rejects the schema
// or options.
func newProtocol(t *testing.T, schema *arrow.Schema, options Options) *Protocol {
	t.Helper()
	protocol, err := New(schema, options)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return protocol
}

// encodeIPC canonicalizes input and fails the test when the input is rejected.
func encodeIPC(t *testing.T, protocol *Protocol, input []byte) *Payload {
	t.Helper()
	payload, err := protocol.EncodeIPC(input)
	if err != nil {
		t.Fatalf("EncodeIPC: %v", err)
	}
	return payload
}

// estimateIPC runs the admission estimate and fails the test on an input error.
func estimateIPC(t *testing.T, protocol *Protocol, input []byte) int64 {
	t.Helper()
	estimate, err := protocol.EstimateIPCRetainedSize(input)
	if err != nil {
		t.Fatalf("EstimateIPCRetainedSize: %v", err)
	}
	return estimate
}

// assertEstimateCoversPayload pins that the admission estimate reserved at
// least the bytes the encoded payload actually retains.
func assertEstimateCoversPayload(t *testing.T, estimate int64, payload *Payload) {
	t.Helper()
	if estimate < payload.RetainedSize() {
		t.Fatalf("estimate %d under-reserves payload size %d", estimate, payload.RetainedSize())
	}
}

// ipcTestBufferEntry returns the metadata entry of the first RecordBatch buffer
// whose offset and length satisfy match. missing names the failure when no
// buffer does.
func ipcTestBufferEntry(
	t *testing.T,
	batch flatbuffers.Table,
	match func(offset, length uint64) bool,
	missing string,
) uint64 {
	t.Helper()
	start, count := ipcTestVector(t, batch, recordBatchBuffersSlot)
	for index := uint64(0); index < count; index++ {
		entry := start + index*16
		offset := binary.LittleEndian.Uint64(batch.Bytes[entry : entry+8])
		length := binary.LittleEndian.Uint64(batch.Bytes[entry+8 : entry+16])
		if match(offset, length) {
			return entry
		}
	}
	t.Fatal(missing)
	return 0
}

// ipcTestCompressionField returns the RecordBatch's compression field position
// and fails the test when the field is absent.
func ipcTestCompressionField(t *testing.T, batch flatbuffers.Table) uint64 {
	t.Helper()
	position, present, err := ipcTableField(batch, recordBatchCompressionSlot, 4)
	if err != nil || !present {
		t.Fatalf("compression field: present=%t err=%v", present, err)
	}
	return position
}

// ipcTestSolePrefixedBuffer returns the metadata entry of the single RecordBatch
// buffer that carries a size prefix. Every other buffer must be empty.
func ipcTestSolePrefixedBuffer(t *testing.T, batch flatbuffers.Table) uint64 {
	t.Helper()
	start, count := ipcTestVector(t, batch, recordBatchBuffersSlot)
	prefixed := uint64(0)
	for index := uint64(0); index < count; index++ {
		entry := start + index*16
		length := binary.LittleEndian.Uint64(batch.Bytes[entry+8 : entry+16])
		if length == 0 {
			continue
		}
		if prefixed != 0 || length < 8 {
			t.Fatal("expected one compressed buffer with a size prefix")
		}
		prefixed = entry
	}
	if prefixed == 0 {
		t.Fatal("compressed IPC has no buffer prefix")
	}
	return prefixed
}

func strPtr(value string) *string { return &value }

func TestEncodeIPCCanonicalizesOneBatch(t *testing.T) {
	schema := idSchema(nil)
	protocol := newProtocol(t, schema, Options{})
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2})
	defer record.Release()

	input := serializeRecords(t, schema, record)
	payload := encodeIPC(t, protocol, input)
	for index := range input {
		input[index] = 0
	}
	if got := payload.UnitCount(); got != 2 {
		t.Fatalf("UnitCount = %d, want 2", got)
	}
	want := []int32{1, 2}
	if got := readIDs(t, payload.IPCBytes()); !equalInt32(got, want) {
		t.Fatalf("canonical ids = %v, want %v", got, want)
	}
}

func TestIPCBodyLimitAppliesToInputAndCanonicalReads(t *testing.T) {
	schema := idSchema(nil)
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2, 3, 4, 5})
	defer record.Release()
	input := serializeRecords(t, schema, record)
	limited, err := New(schema, Options{MaxBufferedPayloadBytes: 8})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, err = limited.EncodeIPC(input)
	assertInvalidIPCContains(t, err, "arrow protocol: IPC: record batch read failed:", "24 exceeds limit 8")
	_, err = limited.decodeCanonicalIPC(input)
	if err == nil || !strings.HasPrefix(err.Error(), "arrow protocol: IPC: record batch read failed:") || !strings.Contains(err.Error(), "24 exceeds limit 8") {
		t.Fatalf("decodeCanonicalIPC error = %v", err)
	}
	allowed, err := New(schema, Options{MaxBufferedPayloadBytes: 24})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := allowed.EncodeIPC(input)
	if err != nil {
		t.Fatalf("EncodeIPC at limit: %v", err)
	}
	decoded, err := allowed.decodeCanonicalIPC(payload.IPCBytes())
	if err != nil {
		t.Fatalf("decodeCanonicalIPC at limit: %v", err)
	}
	decoded.Release()
}

func TestEncodeRecordBatchClassifiesBodyLimit(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.BinaryTypes.StringView}}, nil)
	builder := array.NewStringViewBuilder(memory.DefaultAllocator)
	builder.Append("value")
	column := builder.NewArray()
	builder.Release()
	defer column.Release()
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	defer batch.Release()
	p, err := New(schema, Options{MaxBufferedPayloadBytes: 8})
	if err != nil {
		t.Fatal(err)
	}
	_, err = p.EncodeRecordBatch(batch)
	assertInvalidIPCContains(t, err, "arrow protocol: decode canonical IPC for Flight planning: arrow protocol: IPC: record batch read failed:", "16 exceeds limit 8")
}

func TestEncodeIPCInputValidation(t *testing.T) {
	schema := idSchema(nil)
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	protocol := newProtocol(t, schema, Options{Allocator: allocator})
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1})
	defer record.Release()
	stream := serializeRecords(t, schema, record)
	zeroRows := idBatch(t, memory.DefaultAllocator, schema, nil)
	defer zeroRows.Release()
	zeroRowStream := serializeRecords(t, schema, zeroRows)
	twoBatches := serializeRecords(t, schema, record, record)

	otherSchema := arrow.NewSchema([]arrow.Field{{
		Name: "other", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
	}}, nil)
	otherRecord := idBatch(t, memory.DefaultAllocator, otherSchema, []int32{1})
	defer otherRecord.Release()
	mismatch := serializeRecords(t, otherSchema, otherRecord)

	var fileBytes bytes.Buffer
	fileWriter, err := ipc.NewFileWriter(&fileBytes, ipc.WithSchema(schema))
	if err != nil {
		t.Fatalf("NewFileWriter: %v", err)
	}
	if err := fileWriter.Write(record); err != nil {
		t.Fatalf("write IPC file: %v", err)
	}
	if err := fileWriter.Close(); err != nil {
		t.Fatalf("close IPC file: %v", err)
	}

	for _, test := range []struct {
		name      string
		data      []byte
		want      string
		preflight bool
	}{{
		name: "empty",
		data: nil,
		want: "arrow protocol: IPC input is empty",
	}, {
		name: "schema mismatch",
		data: mismatch,
		want: "arrow protocol: IPC schema does not exactly match stream schema",
	}, {
		name: "zero rows",
		data: zeroRowStream,
		want: "arrow protocol: IPC RecordBatch must contain at least one row",
	}, {
		name:      "no batch",
		data:      serializeRecords(t, schema),
		want:      "arrow protocol: IPC stream contains no RecordBatch",
		preflight: true,
	}, {
		name:      "multiple batches",
		data:      twoBatches,
		want:      "arrow protocol: IPC stream must contain exactly one RecordBatch (found extra batch)",
		preflight: true,
	}, {
		name:      "invalid stream header",
		data:      stream[:4],
		want:      "arrow protocol: IPC message extends beyond 4-byte input",
		preflight: true,
	}, {
		name:      "truncated first batch",
		data:      stream[:len(stream)-9],
		want:      fmt.Sprintf("arrow protocol: IPC message extends beyond %d-byte input", len(stream)-9),
		preflight: true,
	}, {
		name:      "truncated second batch",
		data:      twoBatches[:len(twoBatches)-9],
		want:      fmt.Sprintf("arrow protocol: IPC message extends beyond %d-byte input", len(twoBatches)-9),
		preflight: true,
	}} {
		t.Run(test.name, func(t *testing.T) {
			if test.preflight {
				_, err := protocol.EstimateIPCRetainedSize(test.data)
				assertInvalidIPC(t, err, test.want)
			}
			_, err := protocol.EncodeIPC(test.data)
			assertInvalidIPC(t, err, test.want)
			allocator.AssertSize(t, 0)
		})
	}

	for _, test := range []struct {
		name string
		data []byte
		// want is the exact SDK message. Empty checks only the prefix and class.
		want string
	}{
		{name: "truncated stream", data: stream[:len(stream)/2]},
		{name: "file format", data: bytes.Clone(fileBytes.Bytes())},
		{name: "garbage", data: []byte("not IPC at all")},
		{
			name: "trailing bytes",
			data: append(bytes.Clone(stream), 'x'),
			want: "arrow protocol: IPC stream contains 1 trailing bytes",
		},
		{
			name: "concatenated streams",
			data: append(bytes.Clone(stream), stream...),
			want: fmt.Sprintf("arrow protocol: IPC stream contains %d trailing bytes", len(stream)),
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, estimateErr := protocol.EstimateIPCRetainedSize(test.data)
			_, encodeErr := protocol.EncodeIPC(test.data)
			if test.want != "" {
				assertInvalidIPC(t, estimateErr, test.want)
				assertInvalidIPC(t, encodeErr, test.want)
			} else {
				assertInvalidIPCPrefix(t, estimateErr, "arrow protocol:")
				assertInvalidIPCPrefix(t, encodeErr, "arrow protocol:")
			}
			allocator.AssertSize(t, 0)
		})
	}

	// An end-of-stream marker is optional. The writer's 8-byte marker and the
	// legacy 4-byte zero marker are both valid when they end the stream.
	const eosBytes = 8
	withoutEOS := stream[:len(stream)-eosBytes]
	for _, test := range []struct {
		name string
		data []byte
	}{
		{name: "EOS removed", data: bytes.Clone(withoutEOS)},
		{name: "legacy zero marker", data: append(bytes.Clone(withoutEOS), 0, 0, 0, 0)},
	} {
		t.Run(test.name, func(t *testing.T) {
			estimate := estimateIPC(t, protocol, test.data)
			payload := encodeIPC(t, protocol, test.data)
			assertEstimateCoversPayload(t, estimate, payload)
			assertPayloadMatchesRecord(t, protocol, payload, record)
			allocator.AssertSize(t, 0)
		})
	}
}

func TestEncodeIPCClassifiesCanonicalizationErrors(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	schema := idSchema(nil)
	protocol := newProtocol(t, schema, Options{Allocator: allocator})
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{7})
	defer record.Release()
	input := serializeRecords(t, schema, record)

	protocol.compression = Compression(99)
	_, err := protocol.EncodeIPC(input)
	assertInvalidIPC(
		t,
		err,
		"arrow protocol: canonicalize IPC RecordBatch: arrow protocol: unsupported IPC compression 99",
	)
	allocator.AssertSize(t, 0)
}

func TestEncodeRecordBatchRejectsInvalidUTF8(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: arrow.BinaryTypes.String}}, nil)
	offsets := memory.NewBufferBytes([]byte{0, 0, 0, 0, 1, 0, 0, 0})
	values := memory.NewBufferBytes([]byte{0xff})
	data := array.NewData(arrow.BinaryTypes.String, 1, []*memory.Buffer{nil, offsets, values}, nil, 0, 0)
	offsets.Release()
	values.Release()
	column := array.MakeFromData(data)
	data.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	column.Release()
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatal(err)
	}
	_, err = protocol.EncodeRecordBatch(record)
	want := "arrow protocol: RecordBatch is invalid: column 0 (value): arrow/array: string at index 0 is not valid utf8: \xff"
	var classified interface{ IsRetryable() bool }
	if err == nil || err.Error() != want || !errors.As(err, &classified) || classified.IsRetryable() {
		t.Fatalf("EncodeRecordBatch error = %v, want %q and non-retryable", err, want)
	}
}

func TestEncodeIPCRejectsInvalidDecodedBatches(t *testing.T) {
	for _, test := range []struct {
		name   string
		values []*string
		mutate func(*testing.T, []byte, flatbuffers.Table, []byte)
		// maxEstimate bounds the preflight estimate. Zero leaves it unchecked.
		maxEstimate int64
	}{
		{
			name:   "non-monotonic string offsets",
			values: []*string{strPtr("x")},
			mutate: func(t *testing.T, _ []byte, batch flatbuffers.Table, body []byte) {
				start, count := ipcTestVector(t, batch, recordBatchBuffersSlot)
				if count != 3 {
					t.Fatalf("buffer count = %d, want 3", count)
				}
				offsetBuffer := binary.LittleEndian.Uint64(batch.Bytes[start+16 : start+24])
				binary.LittleEndian.PutUint32(body[offsetBuffer:offsetBuffer+4], 8)
				binary.LittleEndian.PutUint32(body[offsetBuffer+4:offsetBuffer+8], 1)
			},
		},
		{
			name: "out-of-range string offsets",
			values: []*string{
				strPtr(strings.Repeat("x", 12)),
				strPtr(strings.Repeat("y", 12)),
			},
			mutate: func(t *testing.T, _ []byte, batch flatbuffers.Table, body []byte) {
				start, count := ipcTestVector(t, batch, recordBatchBuffersSlot)
				if count != 3 {
					t.Fatalf("buffer count = %d, want 3", count)
				}
				offsetBuffer := binary.LittleEndian.Uint64(batch.Bytes[start+16 : start+24])
				binary.LittleEndian.PutUint32(body[offsetBuffer:offsetBuffer+4], 0)
				binary.LittleEndian.PutUint32(body[offsetBuffer+4:offsetBuffer+8], 12)
				binary.LittleEndian.PutUint32(body[offsetBuffer+8:offsetBuffer+12], 4)
			},
		},
		{
			name:        "all-null bitmap with empty buffers",
			values:      []*string{nil},
			maxEstimate: 1 << 20,
			mutate: func(t *testing.T, _ []byte, batch flatbuffers.Table, _ []byte) {
				rowCountPosition, present, err := ipcTableField(batch, recordBatchLengthSlot, 8)
				if err != nil || !present {
					t.Fatalf("RecordBatch row count: present=%t err=%v", present, err)
				}
				binary.LittleEndian.PutUint64(batch.Bytes[rowCountPosition:rowCountPosition+8], math.MaxInt32)
				nodesStart, nodesCount := ipcTestVector(t, batch, recordBatchNodesSlot)
				if nodesCount != 1 {
					t.Fatalf("node count = %d, want 1", nodesCount)
				}
				binary.LittleEndian.PutUint64(batch.Bytes[nodesStart:nodesStart+8], math.MaxInt32)
				binary.LittleEndian.PutUint64(batch.Bytes[nodesStart+8:nodesStart+16], math.MaxInt32)
				buffersStart, buffersCount := ipcTestVector(t, batch, recordBatchBuffersSlot)
				for index := uint64(0); index < buffersCount; index++ {
					entry := buffersStart + index*16
					binary.LittleEndian.PutUint64(batch.Bytes[entry:entry+8], 0)
					binary.LittleEndian.PutUint64(batch.Bytes[entry+8:entry+16], 0)
				}
			},
		}, {
			name:   "row count below column length",
			values: []*string{strPtr("a"), strPtr("b")},
			mutate: func(t *testing.T, _ []byte, batch flatbuffers.Table, _ []byte) {
				rowCountPosition, present, err := ipcTableField(batch, recordBatchLengthSlot, 8)
				if err != nil || !present {
					t.Fatalf("RecordBatch row count: present=%t err=%v", present, err)
				}
				binary.LittleEndian.PutUint64(batch.Bytes[rowCountPosition:rowCountPosition+8], 1)
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			schema, record, input := stringIPC(t, memory.DefaultAllocator, test.values)
			record.Release()
			_, batch, body := ipcBatchParts(t, input)
			test.mutate(t, input, batch, body)

			protocol := newProtocol(t, schema, Options{Allocator: allocator})
			estimate, err := protocol.EstimateIPCRetainedSize(input)
			if err != nil {
				t.Fatalf("EstimateIPCRetainedSize: %v", err)
			}
			if test.maxEstimate != 0 && estimate > test.maxEstimate {
				t.Fatalf("estimate = %d, want at most %d", estimate, test.maxEstimate)
			}
			_, err = protocol.EncodeIPC(input)
			assertInvalidIPCPrefix(t, err, "arrow protocol:")
			allocator.AssertSize(t, 0)
		})
	}
}

func TestRecordBatchRejectsRowMismatch(t *testing.T) {
	schema := idSchema(nil)
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2})
	defer record.Release()
	short := array.NewRecordBatch(schema, []arrow.Array{record.Column(0)}, 1)
	defer short.Release()
	protocol := newProtocol(t, schema, Options{})

	_, err := protocol.EncodeRecordBatch(short)
	assertInvalidIPC(t, err, "arrow protocol: column 0 has 2 rows, RecordBatch has 1")
}

func TestNonNullableFieldRejectsNulls(t *testing.T) {
	schema := idSchema(nil)
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendValues([]int32{1, 0}, []bool{true, false})
	column := builder.NewArray()
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 2)
	defer record.Release()
	protocol := newProtocol(t, schema, Options{})
	want := `arrow protocol: column 0 ("id") is non-nullable but has 1 nulls`

	_, err := protocol.EncodeRecordBatch(record)
	assertInvalidIPC(t, err, want)
	_, err = protocol.EncodeIPC(serializeRecords(t, schema, record))
	assertInvalidIPC(t, err, want)
}

func TestIPCRetainedSizeCoversCanonicalPayload(t *testing.T) {
	schema, record := binaryBatch(t, memory.DefaultAllocator, 512, 64)
	defer record.Release()
	protocol := newProtocol(t, schema, Options{})

	input := serializeRecords(t, schema, record)
	estimate := estimateIPC(t, protocol, input)
	payload := encodeIPC(t, protocol, input)
	assertEstimateCoversPayload(t, estimate, payload)
}

// TestUncompressedIPCAdmitsLargeBatch pins that an uncompressed batch is
// charged about twice its wire size. The 20 MiB values buffer is already in
// the wire body, so counting it again pushed the estimate past the 64 MiB
// default admission limit.
func TestUncompressedIPCAdmitsLargeBatch(t *testing.T) {
	const (
		rows         = 5 << 20
		defaultLimit = int64(64 << 20)
	)
	schema := idSchema(nil)
	record := idBatch(t, memory.DefaultAllocator, schema, make([]int32, rows))
	defer record.Release()
	input := serializeRecords(t, schema, record)
	protocol := newProtocol(t, schema, Options{})

	estimate := estimateIPC(t, protocol, input)
	if estimate > defaultLimit {
		t.Fatalf("estimate %d for %d-byte input exceeds limit %d",
			estimate, len(input), defaultLimit)
	}
	payload := encodeIPC(t, protocol, input)
	assertEstimateCoversPayload(t, estimate, payload)
	if got := payload.UnitCount(); got != rows {
		t.Fatalf("UnitCount = %d, want %d", got, rows)
	}
}

func TestIPCBufferAliasIsChargedPerEntry(t *testing.T) {
	schema := idSchema(nil)
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{11, 22})
	defer record.Release()
	input := serializeRecords(t, schema, record)
	protocol := newProtocol(t, schema, Options{})
	originalEstimate, err := protocol.EstimateIPCRetainedSize(input)
	if err != nil {
		t.Fatalf("EstimateIPCRetainedSize(original): %v", err)
	}

	aliased := bytes.Clone(input)
	_, batch, _ := ipcBatchParts(t, aliased)
	buffersStart, buffersCount := ipcTestVector(t, batch, recordBatchBuffersSlot)
	if buffersCount != 2 {
		t.Fatalf("buffer count = %d, want 2", buffersCount)
	}
	validityEntry := buffersStart
	valuesEntry := buffersStart + 16
	valuesOffset := binary.LittleEndian.Uint64(batch.Bytes[valuesEntry : valuesEntry+8])
	valuesLength := binary.LittleEndian.Uint64(batch.Bytes[valuesEntry+8 : valuesEntry+16])
	binary.LittleEndian.PutUint64(batch.Bytes[validityEntry:validityEntry+8], valuesOffset)
	binary.LittleEndian.PutUint64(batch.Bytes[validityEntry+8:validityEntry+16], valuesLength)

	aliasedEstimate, err := protocol.EstimateIPCRetainedSize(aliased)
	if err != nil {
		t.Fatalf("EstimateIPCRetainedSize(aliased): %v", err)
	}
	if got, want := aliasedEstimate-originalEstimate, int64(valuesLength)*2; got != want {
		t.Fatalf("alias charge increased estimate by %d, want %d", got, want)
	}
}

func TestIPCPreflightRejectsMalformedMetadata(t *testing.T) {
	schema := idSchema(nil)
	values := make([]int32, 128)
	for index := range values {
		values[index] = 7
	}
	record := idBatch(t, memory.DefaultAllocator, schema, values)
	defer record.Release()
	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, record)
	message, _, _ := ipcBatchParts(t, input)
	metadataStart := bytes.Index(input, message.Bytes)
	if metadataStart < 4 {
		t.Fatal("RecordBatch metadata not found in IPC input")
	}
	metadataEnd := metadataStart + len(message.Bytes)
	input = append(input[:metadataEnd:metadataEnd], append(make([]byte, 16), input[metadataEnd:]...)...)
	binary.LittleEndian.PutUint32(input[metadataStart-4:metadataStart], uint32(len(message.Bytes)+16))

	mutations := []struct {
		name   string
		want   string
		mutate func(*testing.T, []byte, flatbuffers.Table, flatbuffers.Table, []byte)
	}{
		{
			name: "bad vtable delta",
			want: "invalid IPC table vtable position",
			mutate: func(t *testing.T, data []byte, message, _ flatbuffers.Table, _ []byte) {
				deltaPosition := uint64(message.Pos)
				binary.LittleEndian.PutUint32(message.Bytes[deltaPosition:deltaPosition+4], math.MaxInt32)
			},
		},
		{
			name: "odd record batch vtable length",
			want: "invalid IPC table bounds",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, _ []byte) {
				// The RecordBatch vtable is 12 bytes, so 13 stays inside the
				// metadata; only the odd length makes the table invalid.
				ipcTestCompressionField(t, batch)
				vtable := ipcTestVTablePosition(t, batch)
				binary.LittleEndian.PutUint16(batch.Bytes[vtable:vtable+2], 13)
			},
		},
		{
			name: "field bounds",
			want: "invalid IPC table field bounds",
			mutate: func(t *testing.T, _ []byte, message, _ flatbuffers.Table, _ []byte) {
				vtable := ipcTestVTablePosition(t, message)
				binary.LittleEndian.PutUint16(
					message.Bytes[vtable+messageBodyLengthSlot:vtable+messageBodyLengthSlot+2],
					math.MaxUint16,
				)
			},
		},
		{
			name: "unknown header",
			want: "unsupported IPC message header type 99",
			mutate: func(t *testing.T, _ []byte, message, _ flatbuffers.Table, _ []byte) {
				position, present, err := ipcTableField(message, messageHeaderTypeSlot, 1)
				if err != nil || !present {
					t.Fatalf("header type field: present=%t err=%v", present, err)
				}
				message.Bytes[position] = 99
			},
		},
		{
			name: "codec 2",
			want: "unsupported IPC compression codec 2",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, _ []byte) {
				compression, err := ipcIndirectTable(batch.Bytes, ipcTestCompressionField(t, batch))
				if err != nil {
					t.Fatalf("compression table: %v", err)
				}
				codecPosition, present, err := ipcTableField(compression, compressionCodecSlot, 1)
				if err != nil || !present {
					t.Fatalf("codec field: present=%t err=%v", present, err)
				}
				compression.Bytes[codecPosition] = 2
			},
		},
		{
			name: "method 1",
			want: "unsupported IPC compression method 1",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, _ []byte) {
				compressionPosition := ipcTestCompressionField(t, batch)
				// Use the reserved metadata bytes for a complete compression table.
				vtable := len(batch.Bytes) - 16
				table := vtable + 8
				binary.LittleEndian.PutUint16(batch.Bytes[vtable:vtable+2], 8)
				binary.LittleEndian.PutUint16(batch.Bytes[vtable+2:vtable+4], 6)
				binary.LittleEndian.PutUint16(batch.Bytes[vtable+4:vtable+6], 4)
				binary.LittleEndian.PutUint16(batch.Bytes[vtable+6:vtable+8], 5)
				binary.LittleEndian.PutUint32(batch.Bytes[table:table+4], 8)
				batch.Bytes[table+4] = 1
				batch.Bytes[table+5] = 1
				binary.LittleEndian.PutUint32(
					batch.Bytes[compressionPosition:compressionPosition+4],
					uint32(uint64(table)-compressionPosition),
				)
			},
		},
		{
			name: "buffer past body",
			want: "range at",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, body []byte) {
				entry := ipcTestBufferEntry(t, batch,
					func(_, length uint64) bool { return length != 0 },
					"compressed IPC has no non-empty buffer")
				binary.LittleEndian.PutUint64(batch.Bytes[entry:entry+8], uint64(len(body)))
			},
		},
		{
			name: "prefix -2",
			want: "declares invalid uncompressed size -2",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, body []byte) {
				entry := ipcTestBufferEntry(t, batch,
					func(_, length uint64) bool { return length >= 8 },
					"compressed IPC has no buffer prefix")
				offset := binary.LittleEndian.Uint64(batch.Bytes[entry : entry+8])
				binary.LittleEndian.PutUint64(body[offset:offset+8], ^uint64(0)-1)
			},
		},
		{
			name: "length 7",
			want: "is 7 bytes, smaller than its size prefix",
			mutate: func(t *testing.T, _ []byte, _ flatbuffers.Table, batch flatbuffers.Table, body []byte) {
				entry := ipcTestBufferEntry(t, batch,
					func(_, length uint64) bool { return length >= 8 },
					"compressed IPC has no non-empty buffer")
				binary.LittleEndian.PutUint64(batch.Bytes[entry+8:entry+16], 7)
			},
		},
	}

	for _, mutation := range mutations {
		t.Run(mutation.name, func(t *testing.T) {
			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			protocol := newProtocol(t, schema, Options{Allocator: allocator})
			data := bytes.Clone(input)
			message, batch, body := ipcBatchParts(t, data)
			mutation.mutate(t, data, message, batch, body)
			_, err := protocol.EstimateIPCRetainedSize(data)
			assertInvalidIPCPrefix(t, err, "arrow protocol:")
			if !strings.Contains(err.Error(), mutation.want) {
				t.Fatalf("error = %q, want substring %q", err, mutation.want)
			}
			allocator.AssertSize(t, 0)
		})
	}
}

func TestIPCTableFieldSlotBounds(t *testing.T) {
	data := make([]byte, 16)
	binary.LittleEndian.PutUint16(data[0:2], 6)
	binary.LittleEndian.PutUint16(data[2:4], 8)
	binary.LittleEndian.PutUint16(data[4:6], 4)
	binary.LittleEndian.PutUint32(data[8:12], 8)
	table := flatbuffers.Table{Bytes: data, Pos: 8}

	position, present, err := ipcTableField(table, 4, 4)
	if err != nil || !present || position != 12 {
		t.Fatalf("present field: position=%d present=%t err=%v", position, present, err)
	}
	_, present, err = ipcTableField(table, 6, 1)
	if err != nil || present {
		t.Fatalf("absent field: present=%t err=%v", present, err)
	}
}

func TestCompressedIPCExpansionPreflight(t *testing.T) {
	const (
		rows       = 4_096
		valueBytes = 2_048
		valueTotal = int64(rows) * valueBytes
	)
	schema, record := binaryBatch(t, memory.DefaultAllocator, rows, valueBytes)
	defer record.Release()

	for _, test := range []struct {
		name   string
		option ipc.Option
	}{
		{name: "LZ4", option: ipc.WithLZ4()},
		{name: "Zstd", option: ipc.WithZstd()},
	} {
		t.Run(test.name, func(t *testing.T) {
			input := serializeRecordsWithOptions(t, schema, []ipc.Option{test.option}, record)
			if int64(len(input)) >= valueTotal/4 {
				t.Fatalf("compressed input size %d is not a bomb fixture", len(input))
			}

			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			protocol := newProtocol(t, schema, Options{Allocator: allocator})
			estimate := estimateIPC(t, protocol, input)
			const admissionLimit = valueTotal / 2
			if estimate <= admissionLimit {
				t.Fatalf("estimate %d does not reject limit %d", estimate, admissionLimit)
			}
			allocator.AssertSize(t, 0)
		})
	}
}

func TestCompressedIPCUnderAdmissionLimit(t *testing.T) {
	const admissionLimit = 1 << 20
	schema, record := binaryBatch(t, memory.DefaultAllocator, 8, 64)
	defer record.Release()
	protocol := newProtocol(t, schema, Options{})
	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, record)
	estimate := estimateIPC(t, protocol, input)
	if estimate >= admissionLimit {
		t.Fatalf("estimate %d exceeds admission limit %d", estimate, admissionLimit)
	}
	payload := encodeIPC(t, protocol, input)
	assertEstimateCoversPayload(t, estimate, payload)
	assertPayloadMatchesRecord(t, protocol, payload, record)
}

// TestCompressedIPCOutputBoundsRetainedSize pins that a compressed payload is
// charged for its compressed bytes. The payload keeps the output's backing
// array, so the output must not be pre-sized to the decoded size.
func TestCompressedIPCOutputBoundsRetainedSize(t *testing.T) {
	const (
		rows       = 4_096
		valueBytes = 2_048
		valueTotal = int64(rows) * valueBytes
	)
	schema, record := binaryBatch(t, memory.DefaultAllocator, rows, valueBytes)
	defer record.Release()
	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, record)

	protocol := newProtocol(t, schema, Options{Compression: CompressionZstd})
	estimate := estimateIPC(t, protocol, input)
	payload := encodeIPC(t, protocol, input)
	if got := payload.RetainedSize(); got > valueTotal/4 {
		t.Fatalf("RetainedSize %d for %d decoded bytes, want under %d",
			got, valueTotal, valueTotal/4)
	}
	assertEstimateCoversPayload(t, estimate, payload)
	assertPayloadMatchesRecord(t, protocol, payload, record)
}

type dictionaryExtension struct{ arrow.ExtensionBase }

func (*dictionaryExtension) ArrayType() reflect.Type                  { return nil }
func (*dictionaryExtension) ExtensionName() string                    { return "test.dictionary" }
func (*dictionaryExtension) ExtensionEquals(arrow.ExtensionType) bool { return false }
func (*dictionaryExtension) Serialize() string                        { return "" }
func (*dictionaryExtension) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return nil, nil
}
func (*dictionaryExtension) String() string { return "test.dictionary" }

func TestUnsupportedSchemaTypesAreRejected(t *testing.T) {
	dict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String}
	viewMessage := "arrow protocol: nested view fields are not supported by Flight encoding"
	dictMessage := "arrow protocol: only top-level dictionary fields are supported by Flight encoding"
	tests := []struct {
		name string
		typ  arrow.DataType
		want string
	}{
		{"list string view", arrow.ListOf(arrow.BinaryTypes.StringView), viewMessage},
		{"struct dictionary", arrow.StructOf(arrow.Field{Name: "d", Type: dict}), dictMessage},
		{"extension dictionary", &dictionaryExtension{arrow.ExtensionBase{Storage: dict}}, dictMessage},
		{"dense union", arrow.DenseUnionOf([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32}}, []arrow.UnionTypeCode{0}), "arrow protocol: dense union fields are not supported by Flight encoding"},
		{"struct binary view", arrow.StructOf(arrow.Field{Name: "v", Type: arrow.BinaryTypes.BinaryView}), viewMessage},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: test.typ}}, nil)
			_, err := New(schema, Options{})
			var classified interface{ IsRetryable() bool }
			if err == nil || err.Error() != test.want || !errors.As(err, &classified) || classified.IsRetryable() {
				t.Fatalf("New error = %v, want %q and non-retryable", err, test.want)
			}
		})
	}
}

func TestCompressedIPCDeclaredSizeOverflowIsRejected(t *testing.T) {
	builder := flatbuffers.NewBuilder(128)
	builder.StartObject(2)
	compression := builder.EndObject()

	builder.StartVector(16, 2, 8)
	for index := 1; index >= 0; index-- {
		builder.Prep(8, 16)
		builder.PrependInt64(8)
		builder.PrependInt64(int64(index * 8))
	}
	buffers := builder.EndVector(2)

	builder.StartObject(5)
	builder.PrependUOffsetTSlot(2, buffers, 0)
	builder.PrependUOffsetTSlot(3, compression, 0)
	recordBatch := builder.EndObject()
	builder.Finish(recordBatch)

	body := make([]byte, 16)
	binary.LittleEndian.PutUint64(body[:8], math.MaxInt64)
	binary.LittleEndian.PutUint64(body[8:], 1)
	recordBatchTable, err := ipcRootTable(builder.FinishedBytes())
	if err != nil {
		t.Fatalf("IPC record-batch metadata: %v", err)
	}
	_, err = ipcBatchBufferBytes(recordBatchTable, body)
	want := "arrow protocol: declared IPC buffer sizes overflow: int64 size overflow"
	if err == nil || err.Error() != want {
		t.Fatalf("ipcBatchBufferBytes error = %v, want %q", err, want)
	}
}

func TestIPCExpansionAddOverflow(t *testing.T) {
	for _, test := range []struct {
		name  string
		first ipcExpansion
		next  ipcExpansion
	}{
		{"extra bytes", ipcExpansion{extraBytes: math.MaxInt64}, ipcExpansion{extraBytes: 1}},
		{"decoded bytes", ipcExpansion{decodedBodyBytes: math.MaxInt64}, ipcExpansion{decodedBodyBytes: 1}},
		{"buffer entries", ipcExpansion{bufferEntries: math.MaxInt64}, ipcExpansion{bufferEntries: 1}},
	} {
		t.Run(test.name, func(t *testing.T) {
			err := test.first.add(test.next)
			want := "arrow protocol: declared IPC buffer sizes overflow: int64 size overflow"
			if err == nil || err.Error() != want {
				t.Fatalf("ipcExpansion.add error = %v, want %q", err, want)
			}
		})
	}
}

func TestEstimateIPCRetainedSizeOverflow(t *testing.T) {
	schema := idSchema(nil)
	record := idBatch(t, memory.DefaultAllocator, schema, make([]int32, 128))
	defer record.Release()
	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithZstd()}, record)

	for _, test := range []struct {
		name        string
		compression Compression
		prefix      func(int) int64
	}{
		{"input and expansion", CompressionNone, func(int) int64 { return math.MaxInt64 }},
		{"compression overhead", CompressionZstd, func(n int) int64 { return math.MaxInt64 - int64(n) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			data := bytes.Clone(input)
			_, batch, body := ipcBatchParts(t, data)
			entry := ipcTestSolePrefixedBuffer(t, batch)
			offset := binary.LittleEndian.Uint64(batch.Bytes[entry : entry+8])
			binary.LittleEndian.PutUint64(body[offset:offset+8], uint64(test.prefix(len(data))))
			protocol := newProtocol(t, schema, Options{Compression: test.compression})
			_, err := protocol.EstimateIPCRetainedSize(data)
			assertInvalidIPC(t, err, "arrow protocol: declared IPC buffer sizes overflow: int64 size overflow")
		})
	}
}

func TestTypedRecordBatchRoundTripOwnsIPC(t *testing.T) {
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	schema := idSchema(nil)
	protocol, err := New(schema, Options{Allocator: allocator})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if allocator.CurrentAlloc() != 0 {
		t.Fatalf("schema construction retained %d allocator bytes", allocator.CurrentAlloc())
	}

	record := idBatch(t, allocator, schema, []int32{10, 20, 30})
	estimate, err := protocol.EstimateRecordBatchRetainedSize(record)
	if err != nil {
		t.Fatalf("EstimateRecordBatchRetainedSize: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	record.Release()

	if got := payload.UnitCount(); got != 3 {
		t.Fatalf("UnitCount = %d, want 3", got)
	}
	if got := readIDs(t, payload.IPCBytes()); !equalInt32(got, []int32{10, 20, 30}) {
		t.Fatalf("round-trip ids = %v", got)
	}
	if payload.RetainedSize() < int64(len(payload.ipcBytes)) {
		t.Fatalf(
			"RetainedSize = %d, smaller than IPC bytes %d",
			payload.RetainedSize(),
			len(payload.ipcBytes),
		)
	}
	if payload.RetainedSize() > estimate {
		t.Fatalf(
			"actual retained size %d exceeds admission estimate %d",
			payload.RetainedSize(),
			estimate,
		)
	}

	exported := payload.IPCBytes()
	exported[0] ^= 0xff
	if bytes.Equal(exported, payload.IPCBytes()) {
		t.Fatal("IPCBytes returned bytes aliasing the retained payload")
	}
	allocator.AssertSize(t, 0)
}

func TestCanonicalPayloadTakesSerializerOwnership(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	canonical := []byte{1, 2, 3, 4}
	payload, err := protocol.payloadFromCanonicalIPC(canonical, 1, []int64{1}, len(canonical)+128)
	if err != nil {
		t.Fatalf("payloadFromCanonicalIPC: %v", err)
	}
	if &payload.ipcBytes[0] != &canonical[0] {
		t.Fatal("canonical IPC was copied instead of ownership being transferred")
	}
}

func TestExactSchemaMatchIncludesMetadata(t *testing.T) {
	expectedMetadata := arrow.NewMetadata([]string{"owner"}, []string{"expected"})
	actualMetadata := arrow.NewMetadata([]string{"owner"}, []string{"different"})
	protocol, err := New(idSchema(&expectedMetadata), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	record := idBatch(t, memory.DefaultAllocator, idSchema(&actualMetadata), []int32{1})
	defer record.Release()

	if _, err := protocol.EncodeRecordBatch(record); err == nil {
		t.Fatal("typed RecordBatch with different schema metadata accepted")
	}
}

func TestProtocolOwnsPointerBackedSchemaTypes(t *testing.T) {
	listType := arrow.ListOfField(arrow.Field{
		Name: "item", Type: arrow.BinaryTypes.String, Nullable: false,
	})
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "category", Type: listType, Nullable: false,
	}}, nil)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	listType.SetElemNullable(true)
	owned := protocol.schema.Field(0).Type.(*arrow.ListType)
	if owned.ElemField().Nullable {
		t.Fatal("protocol schema shares the caller's list type")
	}
}

func TestSliceReserializesUnacknowledgedSuffix(t *testing.T) {
	schema := idSchema(nil)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2, 3, 4, 5})
	payload, err := protocol.EncodeRecordBatch(record)
	record.Release()
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}

	suffix, err := protocol.Slice(payload, 2)
	if err != nil {
		t.Fatalf("Slice: %v", err)
	}
	if suffix.UnitCount() != 3 {
		t.Fatalf("suffix units = %d, want 3", suffix.UnitCount())
	}
	if got := readIDs(t, suffix.IPCBytes()); !equalInt32(got, []int32{3, 4, 5}) {
		t.Fatalf("suffix ids = %v", got)
	}
	if got := readIDs(t, payload.IPCBytes()); !equalInt32(got, []int32{1, 2, 3, 4, 5}) {
		t.Fatalf("original payload changed after Slice: %v", got)
	}
	if _, err := protocol.Slice(payload, 5); err == nil {
		t.Fatal("Slice accepted a fully acknowledged prefix")
	}
	// The core never slices an unacknowledged payload, so a zero prefix is a bug
	// to surface, not a payload to pass through.
	if _, err := protocol.Slice(payload, 0); err == nil {
		t.Fatal("Slice accepted an unacknowledged prefix")
	}
}

// TestSliceSparseUnionNearItsEnd resends the last row of a sparse-union batch
// after the server acknowledges every row before it. LZ4 and Zstd decode the
// payload into tight buffers of their own, so the slice ends close to the
// codes end. Uncompressed decoded buffers point into the IPC body and have
// spare capacity, so "none" passes even without the padding.
func TestSliceSparseUnionNearItsEnd(t *testing.T) {
	const rows = 3000
	schema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: testSparseUnionType(), Nullable: true}}, nil)
	for _, test := range []struct {
		name        string
		compression Compression
	}{
		{"none", CompressionNone},
		{"lz4", CompressionLZ4},
		{"zstd", CompressionZstd},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocol := newProtocol(t, schema, Options{Compression: test.compression})
			record := sparseUnionBatch(t, schema, rows)
			payload, err := protocol.EncodeRecordBatch(record)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			for _, prefix := range []uint64{rows - 2, rows - 1} {
				suffix, err := protocol.Slice(payload, prefix)
				if err != nil {
					t.Fatalf("Slice(%d): %v", prefix, err)
				}
				decoded, err := protocol.decodeCanonicalIPC(suffix.IPCBytes())
				if err != nil {
					t.Fatalf("decode suffix: %v", err)
				}
				want := array.NewSlice(record.Column(0), int64(prefix), rows)
				assertSparseUnionRows(t, want, decoded.Column(0))
				want.Release()
				decoded.Release()
			}
		})
	}
}

// TestPadUnionCodesCopiesOnlySlicedUnions keeps the copy off the unsliced
// path. The decoded LZ4 codes have less than unionCodeSlackBytes to spare, so
// only the offset decides.
func TestPadUnionCodesCopiesOnlySlicedUnions(t *testing.T) {
	const rows = 3000
	schema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: testSparseUnionType(), Nullable: true}}, nil)
	protocol := newProtocol(t, schema, Options{Compression: CompressionLZ4})
	payload, err := protocol.EncodeRecordBatch(sparseUnionBatch(t, schema, rows))
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	batch, err := protocol.decodeCanonicalIPC(payload.ipcBytes)
	if err != nil {
		t.Fatalf("decodeCanonicalIPC: %v", err)
	}
	defer batch.Release()
	codes := batch.Column(0).Data().Buffers()[1]
	if spare := cap(codes.Bytes()) - codes.Len(); spare >= unionCodeSlackBytes {
		t.Fatalf("decoded codes have %d spare bytes, want fewer than %d", spare, unionCodeSlackBytes)
	}
	if padded := protocol.padUnionCodes(batch); padded != nil {
		padded.Release()
		t.Fatal("padUnionCodes copied an unsliced batch")
	}
	suffix := batch.NewSlice(rows-1, rows)
	defer suffix.Release()
	padded := protocol.padUnionCodes(suffix)
	if padded == nil {
		t.Fatal("padUnionCodes kept the tight codes of a sliced batch")
	}
	defer padded.Release()
	assertSparseUnionRows(t, suffix.Column(0), padded.Column(0))
}

// TestPadUnionCodesCutoff pins the copy rule on a tight 128-byte codes
// buffer. The writer reads [offset, offset+64) for one row, so offsets 63 and
// 64 fit, and 65 needs the copy. Each slice must also write.
func TestPadUnionCodesCutoff(t *testing.T) {
	const rows = 128
	schema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: testSparseUnionType(), Nullable: true}}, nil)
	protocol := newProtocol(t, schema, Options{})
	record := sparseUnionBatch(t, schema, rows)
	if codes := record.Column(0).Data().Buffers()[1]; cap(codes.Bytes()) != rows {
		t.Fatalf("codes capacity = %d, want %d", cap(codes.Bytes()), rows)
	}
	for _, test := range []struct {
		name   string
		offset int64
		copied bool
	}{
		{"inside", 63, false},
		{"at", 64, false},
		{"past", 65, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			slice := record.NewSlice(test.offset, test.offset+1)
			defer slice.Release()
			padded := protocol.padUnionCodes(slice)
			if (padded != nil) != test.copied {
				t.Fatalf("copied = %t, want %t", padded != nil, test.copied)
			}
			if padded != nil {
				defer padded.Release()
				if again := protocol.padUnionCodes(padded); again != nil {
					again.Release()
					t.Fatal("padUnionCodes copied an already padded batch")
				}
			}
			if _, err := protocol.serialize(slice); err != nil {
				t.Fatalf("serialize: %v", err)
			}
		})
	}
}

// TestPadUnionCodesUnderListParent writes a one-row list whose value range is
// the last row of a sparse union with tight codes. The writer slices the
// union by the list offsets, so the union offset is not its own.
func TestPadUnionCodesUnderListParent(t *testing.T) {
	const rows = 3000
	union := testSparseUnionType()
	list := arrow.ListOf(union)
	tests := []struct {
		name string
		typ  arrow.DataType
	}{
		{"list", list},
		{"extension list", extensions.NewOpaqueType(list, "unions", "test")},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			schema := arrow.NewSchema([]arrow.Field{{Name: "l", Type: test.typ, Nullable: true}}, nil)
			protocol := newProtocol(t, schema, Options{})
			values := sparseUnionColumn(t, rows)
			defer values.Release()
			offsets := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{rows - 1, rows}))
			data := array.NewData(test.typ, 1, []*memory.Buffer{nil, offsets}, []arrow.ArrayData{values.Data()}, 0, 0)
			column := array.MakeFromData(data)
			data.Release()
			defer column.Release()
			record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
			defer record.Release()
			payload, err := protocol.EncodeRecordBatch(record)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			decoded, err := protocol.decodeCanonicalIPC(payload.IPCBytes())
			if err != nil {
				t.Fatalf("decode: %v", err)
			}
			defer decoded.Release()
			got := decoded.Column(0)
			if extension, ok := got.(array.ExtensionArray); ok {
				got = extension.Storage()
			}
			want := array.NewSlice(values, rows-1, rows)
			defer want.Release()
			assertSparseUnionRows(t, want, got.(*array.List).ListValues())
		})
	}
}

// TestPadUnionCodesExactUnderExtension checks that an extension over a struct
// keeps the exact offset rule of its storage. Offset 63 fits the tight codes,
// and offset 65 needs the copy.
func TestPadUnionCodesExactUnderExtension(t *testing.T) {
	const rows = 128
	nested := arrow.StructOf(arrow.Field{Name: "u", Type: testSparseUnionType(), Nullable: true})
	ext := extensions.NewOpaqueType(nested, "unions", "test")
	schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: ext, Nullable: true}}, nil)
	protocol := newProtocol(t, schema, Options{})
	child := sparseUnionColumn(t, rows)
	defer child.Release()
	storage, err := array.NewStructArray([]arrow.Array{child}, []string{"u"})
	if err != nil {
		t.Fatalf("NewStructArray: %v", err)
	}
	defer storage.Release()
	column := array.NewExtensionArrayWithStorage(ext, storage)
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	defer record.Release()
	for _, test := range []struct {
		offset int64
		copied bool
	}{{63, false}, {65, true}} {
		slice := record.NewSlice(test.offset, test.offset+1)
		padded := protocol.padUnionCodes(slice)
		if (padded != nil) != test.copied {
			t.Errorf("offset %d: copied = %t, want %t", test.offset, padded != nil, test.copied)
		}
		if padded != nil {
			padded.Release()
		}
		slice.Release()
	}
}

// TestPadUnionCodesKeepsBatchMetadata pads a sliced batch that carries custom
// metadata. The canonical payload must keep it.
func TestPadUnionCodesKeepsBatchMetadata(t *testing.T) {
	const rows = 3000
	schema := arrow.NewSchema([]arrow.Field{{Name: "u", Type: testSparseUnionType(), Nullable: true}}, nil)
	protocol := newProtocol(t, schema, Options{})
	column := sparseUnionColumn(t, rows)
	defer column.Release()
	last := array.NewSlice(column, rows-1, rows)
	defer last.Release()
	metadata := arrow.NewMetadata([]string{"source"}, []string{"test"})
	record := array.NewRecordBatchWithMetadata(schema, []arrow.Array{last}, 1, metadata)
	defer record.Release()
	padded := protocol.padUnionCodes(record)
	if padded == nil {
		t.Fatal("padUnionCodes kept the tight codes of a sliced batch")
	}
	defer padded.Release()
	if got := padded.(arrow.RecordBatchWithMetadata).Metadata(); !got.Equal(metadata) {
		t.Fatalf("padded metadata = %v, want %v", got, metadata)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	reader, err := ipc.NewReader(bytes.NewReader(payload.IPCBytes()))
	if err != nil {
		t.Fatalf("ipc.NewReader: %v", err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("payload has no batch: %v", reader.Err())
	}
	if got := reader.RecordBatch().(arrow.RecordBatchWithMetadata).Metadata(); !got.Equal(metadata) {
		t.Fatalf("payload metadata = %v, want %v", got, metadata)
	}
}

// testSparseUnionType has two children with distinct codes, so a lost or
// zeroed code buffer shows in the decoded rows.
func testSparseUnionType() *arrow.SparseUnionType {
	return arrow.SparseUnionOf(
		[]arrow.Field{
			{Name: "a", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
			{Name: "b", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		},
		[]arrow.UnionTypeCode{0, 7},
	)
}

// sparseUnionBatch returns sparseUnionColumn as a one-column batch.
func sparseUnionBatch(t *testing.T, schema *arrow.Schema, rows int) arrow.RecordBatch {
	t.Helper()
	column := sparseUnionColumn(t, rows)
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	t.Cleanup(record.Release)
	return record
}

// sparseUnionColumn returns rows of testSparseUnionType. Row i has code 0
// with value i when i is even, and code 7 with value -i when i is odd. The
// codes buffer has no spare capacity.
func sparseUnionColumn(t *testing.T, rows int) arrow.Array {
	t.Helper()
	mem := memory.DefaultAllocator
	aBuilder := array.NewInt32Builder(mem)
	defer aBuilder.Release()
	bBuilder := array.NewInt32Builder(mem)
	defer bBuilder.Release()
	codes := make([]byte, rows)
	for i := range rows {
		aBuilder.Append(int32(i))
		bBuilder.Append(int32(-i))
		if i%2 == 1 {
			codes[i] = 7
		}
	}
	a := aBuilder.NewArray()
	defer a.Release()
	b := bBuilder.NewArray()
	defer b.Release()
	typeCodes := memory.NewBufferBytes(codes)
	defer typeCodes.Release()
	return array.NewSparseUnion(testSparseUnionType(), rows, []arrow.Array{a, b}, typeCodes, 0)
}

// assertSparseUnionRows compares the code and the selected value of each row.
func assertSparseUnionRows(t *testing.T, want, got arrow.Array) {
	t.Helper()
	wantUnion, gotUnion := want.(*array.SparseUnion), got.(*array.SparseUnion)
	if wantUnion.Len() != gotUnion.Len() {
		t.Fatalf("rows = %d, want %d", gotUnion.Len(), wantUnion.Len())
	}
	for row := range wantUnion.Len() {
		if gotCode, wantCode := gotUnion.TypeCode(row), wantUnion.TypeCode(row); gotCode != wantCode {
			t.Fatalf("row %d code = %d, want %d", row, gotCode, wantCode)
		}
		gotValue := gotUnion.Field(gotUnion.ChildID(row)).(*array.Int32).Value(row)
		wantValue := wantUnion.Field(wantUnion.ChildID(row)).(*array.Int32).Value(row)
		if gotValue != wantValue {
			t.Fatalf("row %d value = %d, want %d", row, gotValue, wantValue)
		}
	}
}

// TestSliceRejectsPayloadWhoseRowCountDrifted keeps a corrupted invariant on the
// error path. Slicing against a bound past the decoded batch panics, and that
// panic would escape through recovery into the caller's goroutine.
func TestSliceRejectsPayloadWhoseRowCountDrifted(t *testing.T) {
	schema := idSchema(nil)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1, 2, 3, 4})
	defer record.Release()
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}

	drifted := &Payload{ipcBytes: payload.ipcBytes, rows: 64}
	_, err = protocol.Slice(drifted, 32)
	if err == nil || !strings.Contains(err.Error(), "row count changed") {
		t.Fatalf("Slice of a drifted payload = %v, want a row-count error", err)
	}
}

func TestIPCCompressionOptionsRoundTrip(t *testing.T) {
	schema, record := binaryBatch(t, memory.DefaultAllocator, 2_000, 200)
	defer record.Release()

	sizes := make(map[Compression]int)
	for _, compression := range []Compression{
		CompressionNone,
		CompressionLZ4,
		CompressionZstd,
	} {
		protocol, err := New(schema, Options{Compression: compression})
		if err != nil {
			t.Fatalf("New compression %d: %v", compression, err)
		}
		payload, err := protocol.EncodeRecordBatch(record)
		if err != nil {
			t.Fatalf("EncodeRecordBatch compression %d: %v", compression, err)
		}
		sizes[compression] = len(payload.ipcBytes)
		reader, err := ipc.NewReader(bytes.NewReader(payload.IPCBytes()))
		if err != nil {
			t.Fatalf("read compression %d: %v", compression, err)
		}
		if !reader.Next() || reader.RecordBatch().NumRows() != 2_000 {
			t.Fatalf("compression %d did not round-trip: %v", compression, reader.Err())
		}
		reader.Release()
	}
	if sizes[CompressionLZ4] >= sizes[CompressionNone] {
		t.Errorf("LZ4 size %d >= uncompressed %d", sizes[CompressionLZ4], sizes[CompressionNone])
	}
	if sizes[CompressionZstd] >= sizes[CompressionNone] {
		t.Errorf("Zstd size %d >= uncompressed %d", sizes[CompressionZstd], sizes[CompressionNone])
	}
	if _, err := New(schema, Options{Compression: Compression(99)}); err == nil {
		t.Fatal("unsupported compression accepted")
	}
}

// TestTypedAdmissionChargesSliceNotParentBuffers pins the reason admission sizes
// a batch from the rows it covers: a slice shares its parent's buffers, so a
// whole-buffer measurement charges a small slice for the entire parent. Nested
// layouts are covered because slicing rebases only the top-level node, leaving
// a struct's fields and a list's values spanning the whole parent.
func TestTypedAdmissionChargesSliceNotParentBuffers(t *testing.T) {
	const (
		rows       = 20_000
		valueBytes = 512
		sliceRows  = 10
	)
	cases := []struct {
		name  string
		build func(*testing.T) (*arrow.Schema, arrow.RecordBatch)
	}{{
		name: "string",
		build: func(t *testing.T) (*arrow.Schema, arrow.RecordBatch) {
			return binaryBatch(t, memory.DefaultAllocator, rows, valueBytes)
		},
	}, {
		name: "list",
		build: func(t *testing.T) (*arrow.Schema, arrow.RecordBatch) {
			return listBatch(t, memory.DefaultAllocator, rows, valueBytes/8)
		},
	}, {
		name: "struct",
		build: func(t *testing.T) (*arrow.Schema, arrow.RecordBatch) {
			return structBatch(t, memory.DefaultAllocator, rows,
				func(int) int { return valueBytes })
		},
	}}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			schema, record := testCase.build(t)
			defer record.Release()
			protocol, err := New(schema, Options{})
			if err != nil {
				t.Fatalf("New: %v", err)
			}

			slice := record.NewSlice(rows-sliceRows, rows)
			defer slice.Release()
			estimate, err := protocol.EstimateRecordBatchRetainedSize(slice)
			if err != nil {
				t.Fatalf("EstimateRecordBatchRetainedSize: %v", err)
			}
			payload, err := protocol.EncodeRecordBatch(slice)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			if estimate < payload.RetainedSize() {
				t.Fatalf(
					"slice estimate %d under-reserves its %d-byte payload",
					estimate,
					payload.RetainedSize(),
				)
			}
			parentEstimate, err := protocol.EstimateRecordBatchRetainedSize(record)
			if err != nil {
				t.Fatalf("EstimateRecordBatchRetainedSize(parent): %v", err)
			}
			if estimate > parentEstimate/100 {
				t.Fatalf(
					"slice estimate %d tracks the %d-byte parent rather than its own rows",
					estimate,
					parentEstimate,
				)
			}
		})
	}
}

// TestNestedSliceAdmissionCoversHeavyTailRows pins that a nested child's window
// follows its parent's offset. Sizing the wrong rows of a variable-width child
// looks plausible on uniform data, but under-reserves once the sliced rows are
// the large ones.
func TestNestedSliceAdmissionCoversHeavyTailRows(t *testing.T) {
	const (
		rows      = 2_000
		sliceRows = 4
		smallLen  = 16
		largeLen  = 256 * 1024
	)
	schema, record := structBatch(
		t,
		memory.DefaultAllocator,
		rows,
		func(row int) int {
			if row >= rows-sliceRows {
				return largeLen
			}
			return smallLen
		},
	)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	slice := record.NewSlice(rows-sliceRows, rows)
	defer slice.Release()
	estimate, err := protocol.EstimateRecordBatchRetainedSize(slice)
	if err != nil {
		t.Fatalf("EstimateRecordBatchRetainedSize: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(slice)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	if estimate < payload.RetainedSize() {
		t.Fatalf(
			"estimate %d under-reserves the %d-byte heavy-tail payload",
			estimate,
			payload.RetainedSize(),
		)
	}
}

func TestExtensionListWindowChargesOnlyItsRows(t *testing.T) {
	lists := array.NewListBuilder(memory.DefaultAllocator, arrow.BinaryTypes.String)
	defer lists.Release()
	items := lists.ValueBuilder().(*array.StringBuilder)
	lists.Append(true)
	items.Append("x")
	lists.Append(true)
	items.Append(strings.Repeat("y", 1<<20))
	storage := lists.NewArray()
	defer storage.Release()
	extType := extensions.NewOpaqueType(storage.DataType(), "list", "test")
	column := array.NewExtensionArrayWithStorage(extType, storage)
	defer column.Release()
	window := rowWindow{offset: 0, length: 1}
	if got := arrayDataSize(column.Data(), window, make(map[*memory.Buffer]struct{})); got >= 1<<10 {
		t.Fatalf("one-row extension list size = %d, want only the first entry", got)
	}
}

// A batch's custom metadata is written into the IPC message header, where a
// column buffer walk cannot see it, so it is charged separately once it grows
// past the admission slop.
func TestTypedAdmissionChargesRecordBatchMetadata(t *testing.T) {
	const metadataBytes = 512 * 1024
	schema := idSchema(nil)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	plain := idBatch(t, memory.DefaultAllocator, schema, []int32{1})
	defer plain.Release()
	metadata := arrow.NewMetadata(
		[]string{"trace"},
		[]string{strings.Repeat("m", metadataBytes)},
	)
	annotated := array.NewRecordBatchWithMetadata(
		schema,
		plain.Columns(),
		plain.NumRows(),
		metadata,
	)
	defer annotated.Release()

	plainEstimate, err := protocol.EstimateRecordBatchRetainedSize(plain)
	if err != nil {
		t.Fatalf("plain estimate: %v", err)
	}
	estimate, err := protocol.EstimateRecordBatchRetainedSize(annotated)
	if err != nil {
		t.Fatalf("annotated estimate: %v", err)
	}
	if growth := estimate - plainEstimate; growth < metadataBytes {
		t.Fatalf(
			"metadata grew the estimate by %d bytes, want at least %d",
			growth,
			metadataBytes,
		)
	}
	payload, err := protocol.EncodeRecordBatch(annotated)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	if estimate < payload.RetainedSize() {
		t.Fatalf(
			"estimate %d under-reserves the %d-byte annotated payload",
			estimate,
			payload.RetainedSize(),
		)
	}
}

// incompressibleBytes fills value from seed. A compressing writer cannot
// shrink the result, so it stores the buffer with a -1 prefix.
func incompressibleBytes(value []byte, seed uint64) {
	rng := rand.New(rand.NewPCG(seed, 1))
	for index := range value {
		value[index] = byte(rng.Uint64())
	}
}

// variadicBinaryViewBatch builds a BinaryView column whose values each live in
// their own variadic data buffer. valueBytes must exceed the 12-byte inline
// limit.
func variadicBinaryViewBatch(rows, valueBytes int) (*arrow.Schema, arrow.RecordBatch) {
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.BinaryView,
	}}, nil)
	views := make([]byte, 16*rows)
	buffers := []*memory.Buffer{nil, memory.NewBufferBytes(views)}
	value := make([]byte, valueBytes)
	for row := range rows {
		incompressibleBytes(value, uint64(row))
		view := views[16*row:]
		binary.LittleEndian.PutUint32(view[0:4], uint32(valueBytes))
		copy(view[4:8], value[:4])
		binary.LittleEndian.PutUint32(view[8:12], uint32(row))
		buffers = append(buffers, memory.NewBufferBytes(bytes.Clone(value)))
	}
	data := array.NewData(arrow.BinaryTypes.BinaryView, rows, buffers, nil, 0, 0)
	column := array.NewBinaryViewData(data)
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	column.Release()
	return schema, record
}

// TestCompressedIPCEstimateChargesBufferEntries pins that a compressing
// protocol charges each buffer entry for its framing.
func TestCompressedIPCEstimateChargesBufferEntries(t *testing.T) {
	const rows = 5_000
	schema, record := variadicBinaryViewBatch(rows, 13)
	defer record.Release()
	input := serializeRecords(t, schema, record)
	_, batch, _ := ipcBatchParts(t, input)
	_, entries := ipcTestVector(t, batch, recordBatchBuffersSlot)

	plain := newProtocol(t, schema, Options{})
	plainEstimate, err := plain.EstimateIPCRetainedSize(input)
	if err != nil {
		t.Fatalf("EstimateIPCRetainedSize(plain): %v", err)
	}
	protocol := newProtocol(t, schema, Options{Compression: CompressionZstd})
	estimate, err := protocol.EstimateIPCRetainedSize(input)
	if err != nil {
		t.Fatalf("EstimateIPCRetainedSize(zstd): %v", err)
	}
	// The input is doubled, so each entry's framing is doubled too.
	if got, want := estimate-plainEstimate, 2*int64(entries)*compressedBufferEntryBytes; got != want {
		t.Fatalf("zstd charge over plain = %d, want %d", got, want)
	}
	payload := encodeIPC(t, protocol, input)
	assertEstimateCoversPayload(t, estimate, payload)
	assertPayloadMatchesRecord(t, protocol, payload, record)
}

// TestRecordBatchEstimateChargesBufferEntries pins that the pre-encoding
// estimate charges every buffer entry the writer emits: a binary_view column
// with one variadic data buffer per row makes the per-entry padding and
// metadata slots dominate the wire size.
func TestRecordBatchEstimateChargesBufferEntries(t *testing.T) {
	const rows = 20_000
	schema, record := variadicBinaryViewBatch(rows, 13)
	defer record.Release()

	for name, options := range map[string]Options{
		"plain": {},
		"zstd":  {Compression: CompressionZstd},
	} {
		protocol, err := New(schema, options)
		if err != nil {
			t.Fatalf("New(%s): %v", name, err)
		}
		estimate, err := protocol.EstimateRecordBatchRetainedSize(record)
		if err != nil {
			t.Fatalf("EstimateRecordBatchRetainedSize(%s): %v", name, err)
		}
		payload, err := protocol.EncodeRecordBatch(record)
		if err != nil {
			t.Fatalf("EncodeRecordBatch(%s): %v", name, err)
		}
		if estimate < payload.RetainedSize() {
			t.Fatalf(
				"%s estimate %d under-reserves the %d-byte payload",
				name,
				estimate,
				payload.RetainedSize(),
			)
		}
		assertPayloadMatchesRecord(t, protocol, payload, record)
	}
}

// storedBufferStream encodes record as an LZ4 stream with stored (-1) buffers.
// The stream writer ignores the minimum savings, so the bytes come from the
// file writer, minus its magic and footer.
func storedBufferStream(t *testing.T, schema *arrow.Schema, record arrow.RecordBatch) []byte {
	t.Helper()
	var file bytes.Buffer
	writer, err := ipc.NewFileWriter(
		&file,
		ipc.WithSchema(schema),
		ipc.WithLZ4(),
		ipc.WithMinSpaceSavings(0.1),
	)
	if err != nil {
		t.Fatalf("NewFileWriter: %v", err)
	}
	if err := writer.Write(record); err != nil {
		t.Fatalf("write file record: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close file writer: %v", err)
	}
	raw := file.Bytes()
	footer := int(binary.LittleEndian.Uint32(raw[len(raw)-10 : len(raw)-6]))
	return bytes.Clone(raw[8 : len(raw)-10-footer])
}

// TestStoredBuffersDoNotRegrowUncompressedOutput pins that an uncompressed
// output, pre-sized from the decoded body, holds a compressed input that mixes
// stored (-1) buffers with decoded ones. A regrow would double the capacity.
func TestStoredBuffersDoNotRegrowUncompressedOutput(t *testing.T) {
	const (
		rows       = 64
		valueBytes = 4096
	)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "stored", Type: arrow.BinaryTypes.Binary},
		{Name: "decoded", Type: arrow.BinaryTypes.Binary},
	}, nil)
	storedBuilder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	decodedBuilder := array.NewBinaryBuilder(memory.DefaultAllocator, arrow.BinaryTypes.Binary)
	value := make([]byte, valueBytes)
	repeated := bytes.Repeat([]byte{'x'}, valueBytes)
	for row := range rows {
		incompressibleBytes(value, uint64(row))
		storedBuilder.Append(value)
		decodedBuilder.Append(repeated)
	}
	storedColumn, decodedColumn := storedBuilder.NewArray(), decodedBuilder.NewArray()
	storedBuilder.Release()
	decodedBuilder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{storedColumn, decodedColumn}, rows)
	storedColumn.Release()
	decodedColumn.Release()
	defer record.Release()

	input := storedBufferStream(t, schema, record)
	_, batch, body := ipcBatchParts(t, input)
	ipcTestBufferEntry(t, batch, func(offset, length uint64) bool {
		return length >= 8 && int64(binary.LittleEndian.Uint64(body[offset:])) == -1
	}, "fixture has no stored (-1) buffer")

	protocol := newProtocol(t, schema, Options{})
	payload := encodeIPC(t, protocol, input)
	schemaIPC, err := encodeSchemaIPC(protocol.schema)
	if err != nil {
		t.Fatalf("encodeSchemaIPC: %v", err)
	}
	// Go rounds a large buffer up to an 8 KiB page, so the spare space
	// allows one page on top of the schema copy.
	const allocatorPageBytes = 8 << 10
	spare := cap(payload.ipcBytes) - len(payload.ipcBytes)
	if spare > len(schemaIPC)+allocatorPageBytes {
		t.Fatalf("spare capacity %d exceeds schema %d and a page: output regrew",
			spare, len(schemaIPC))
	}
	assertPayloadMatchesRecord(t, protocol, payload, record)
}
