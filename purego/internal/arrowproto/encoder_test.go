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

// ipcTestFrame is one message of an IPC stream: its byte range and header.
type ipcTestFrame struct {
	start, end int64
	headerType byte
	header     flatbuffers.Table
}

// ipcTestFrames splits an IPC stream into its messages, end marker excluded.
func ipcTestFrames(t *testing.T, data []byte) []ipcTestFrame {
	t.Helper()
	var frames []ipcTestFrame
	position := int64(0)
	for position < int64(len(data)) {
		if binary.LittleEndian.Uint32(data[position:position+4]) != ipcContinuationToken {
			t.Fatal("test stream lacks continuation markers")
		}
		metadataLength := int64(binary.LittleEndian.Uint32(data[position+4 : position+8]))
		if metadataLength == 0 {
			break
		}
		metadata, next, err := takeIPCBytes(data, position+8, metadataLength)
		if err != nil {
			t.Fatalf("read IPC metadata: %v", err)
		}
		message, err := ipcRootTable(metadata)
		if err != nil {
			t.Fatalf("read IPC message table: %v", err)
		}
		headerTypePosition, _, err := ipcTableField(message, messageHeaderTypeSlot, 1)
		if err != nil {
			t.Fatalf("read IPC header type: %v", err)
		}
		var bodyLength int64
		if bodyPosition, present, err := ipcTableField(message, messageBodyLengthSlot, 8); err != nil {
			t.Fatalf("read IPC body length: %v", err)
		} else if present {
			bodyLength = int64(binary.LittleEndian.Uint64(message.Bytes[bodyPosition : bodyPosition+8]))
		}
		header, err := ipcMessageHeader(message)
		if err != nil {
			t.Fatalf("read IPC header: %v", err)
		}
		frames = append(frames, ipcTestFrame{position, next + bodyLength, message.Bytes[headerTypePosition], header})
		position = next + bodyLength
	}
	return frames
}

// ipcTestDictionaryHeaders returns the two DictionaryBatch headers in data.
func ipcTestDictionaryHeaders(t *testing.T, data []byte) []flatbuffers.Table {
	t.Helper()
	var headers []flatbuffers.Table
	for _, frame := range ipcTestFrames(t, data) {
		if frame.headerType == ipcHeaderDictionaryBatch {
			headers = append(headers, frame.header)
		}
	}
	if len(headers) != 2 {
		t.Fatalf("dictionary messages = %d, want 2", len(headers))
	}
	return headers
}

// ipcTestSchemaFields returns the stream's Schema table and its top-level fields.
func ipcTestSchemaFields(t *testing.T, data []byte) (flatbuffers.Table, []flatbuffers.Table) {
	t.Helper()
	schema := ipcTestFrames(t, data)[0].header
	start, count := ipcTestVector(t, schema, schemaFieldsSlot)
	fields := make([]flatbuffers.Table, count)
	for index := range fields {
		field, err := ipcIndirectTable(schema.Bytes, start+uint64(index)*4)
		if err != nil {
			t.Fatalf("schema field %d: %v", index, err)
		}
		fields[index] = field
	}
	return schema, fields
}

// ipcTestPointAt points the offset at position to target, both absolute.
func ipcTestPointAt(table flatbuffers.Table, position, target uint64) {
	binary.LittleEndian.PutUint32(table.Bytes[position:position+4], uint32(target-position))
}

// ipcTestSetDictionaryID sets the dictionary id of a dictionary-encoded field
// whose id the writer stored.
func ipcTestSetDictionaryID(t *testing.T, field flatbuffers.Table, id int64) {
	t.Helper()
	position, _, err := ipcTableField(field, fieldDictionarySlot, 4)
	if err != nil {
		t.Fatalf("dictionary encoding: %v", err)
	}
	encoding, err := ipcIndirectTable(field.Bytes, position)
	if err != nil {
		t.Fatalf("dictionary encoding: %v", err)
	}
	idPosition, present, err := ipcTableField(encoding, idSlot, 8)
	if err != nil || !present {
		t.Fatalf("dictionary id: present=%t err=%v", present, err)
	}
	binary.LittleEndian.PutUint64(encoding.Bytes[idPosition:idPosition+8], uint64(id))
}

// nullableSchema returns a schema of nullable fields a, b, ... of types.
func nullableSchema(types ...arrow.DataType) *arrow.Schema {
	fields := make([]arrow.Field, 0, len(types))
	for index, dt := range types {
		fields = append(fields, arrow.Field{Name: string(rune('a' + index)), Type: dt, Nullable: true})
	}
	return arrow.NewSchema(fields, nil)
}

// oneRowBatch returns a one-row batch of schema built by oneRowColumn.
func oneRowBatch(schema *arrow.Schema) arrow.RecordBatch {
	columns := make([]arrow.Array, 0, schema.NumFields())
	for _, field := range schema.Fields() {
		columns = append(columns, oneRowColumn(field.Type))
	}
	record := array.NewRecordBatch(schema, columns, 1)
	for _, column := range columns {
		column.Release()
	}
	return record
}

// oneRowColumn returns a one-row column of type dt: a valid row for a
// dictionary or struct, so their children stay valid, and a null otherwise.
func oneRowColumn(dt arrow.DataType) arrow.Array {
	switch t := dt.(type) {
	case *arrow.DictionaryType:
		values := oneRowColumn(t.ValueType)
		defer values.Release()
		indices := array.NewBuilder(memory.DefaultAllocator, t.IndexType)
		defer indices.Release()
		indices.AppendEmptyValue()
		index := indices.NewArray()
		defer index.Release()
		return array.NewDictionaryArray(t, index, values)
	case *arrow.StructType:
		children := make([]arrow.Array, 0, t.NumFields())
		for _, field := range t.Fields() {
			child := oneRowColumn(field.Type)
			defer child.Release()
			children = append(children, child)
		}
		column, err := array.NewStructArrayWithFields(children, t.Fields())
		if err != nil {
			panic(err)
		}
		return column
	}
	builder := array.NewBuilder(memory.DefaultAllocator, dt)
	defer builder.Release()
	builder.AppendNull()
	return builder.NewArray()
}

// testExtension is a registered extension type over 16-byte values.
type testExtension struct{ arrow.ExtensionBase }

type testExtensionArray struct{ array.ExtensionArrayBase }

func newTestExtension() *testExtension {
	return &testExtension{arrow.ExtensionBase{Storage: &arrow.FixedSizeBinaryType{ByteWidth: 16}}}
}
func (*testExtension) ExtensionName() string { return "zerobus.test" }
func (*testExtension) Serialize() string     { return "" }
func (*testExtension) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return newTestExtension(), nil
}
func (e *testExtension) ExtensionEquals(other arrow.ExtensionType) bool {
	return other.ExtensionName() == e.ExtensionName()
}
func (*testExtension) ArrayType() reflect.Type { return reflect.TypeOf(testExtensionArray{}) }

func registerTestExtension(t *testing.T) *testExtension {
	t.Helper()
	extension := newTestExtension()
	if err := arrow.RegisterExtensionType(extension); err != nil && arrow.GetExtensionType(extension.ExtensionName()) == nil {
		t.Fatalf("register extension: %v", err)
	}
	return extension
}

// TestIPCBufferDemandRejectsInconsistentBatch pins that a RecordBatch whose
// buffer vector, field nodes or variadic counts disagree with the schema is
// rejected before decode. arrow-go reads buffer entries without a bounds check.
func TestIPCBufferDemandRejectsInconsistentBatch(t *testing.T) {
	union := arrow.SparseUnionOf([]arrow.Field{{Name: "i", Type: arrow.PrimitiveTypes.Int32}}, []int8{0})
	setLength := func(slot uint64, length uint32) func(*testing.T, flatbuffers.Table, flatbuffers.Table) {
		return func(t *testing.T, _, batch flatbuffers.Table) {
			start, _ := ipcTestVector(t, batch, slot)
			binary.LittleEndian.PutUint32(batch.Bytes[start-4:start], length)
		}
	}
	setVariadic := func(count int64) func(*testing.T, flatbuffers.Table, flatbuffers.Table) {
		return func(t *testing.T, _, batch flatbuffers.Table) {
			start, _ := ipcTestVector(t, batch, recordBatchVariadicSlot)
			binary.LittleEndian.PutUint64(batch.Bytes[start:start+8], uint64(count))
		}
	}
	setVersion := func(version int16) func(*testing.T, flatbuffers.Table, flatbuffers.Table) {
		return func(t *testing.T, message, _ flatbuffers.Table) {
			position, present, err := ipcTableField(message, messageVersionSlot, 2)
			if err != nil || !present {
				t.Fatalf("message version: present=%t err=%v", present, err)
			}
			binary.LittleEndian.PutUint16(message.Bytes[position:position+2], uint16(version))
		}
	}
	for _, test := range []struct {
		name  string
		dt    arrow.DataType
		patch func(t *testing.T, message, batch flatbuffers.Table)
		want  string
	}{
		{"short buffer vector", arrow.BinaryTypes.Binary, setLength(recordBatchBuffersSlot, 2),
			"declares 2 buffer entries, schema needs 3"},
		{"missing field node", arrow.BinaryTypes.Binary, setLength(recordBatchNodesSlot, 0),
			"has 0 field nodes, schema needs 1"},
		{"missing variadic count", arrow.BinaryTypes.StringView, setLength(recordBatchVariadicSlot, 0),
			"has 0 variadic buffer counts, schema has 1 view columns"},
		{"negative variadic count", arrow.BinaryTypes.StringView, setVariadic(-1),
			"variadic buffer count -1 is invalid"},
		{"variadic count past buffers", arrow.BinaryTypes.StringView, setVariadic(99),
			"variadic buffer count 99 is invalid"},
		{"variadic total past buffers", arrow.BinaryTypes.StringView, setVariadic(1),
			"declares 2 buffer entries, schema needs 3"},
		// Before metadata V5 a union has a validity slot, so a V5 vector is short.
		{"pre-V5 union", union, setVersion(int16(ipcMetadataV5) - 1), "declares 3 buffer entries, schema needs 4"},
		// arrow-go reads the version signed, so -1 predates V5 too.
		{"version -1 union", union, setVersion(-1), "declares 3 buffer entries, schema needs 4"},
		// arrow-go loads dictionaries with pre-V5 rules and cannot read this one.
		{"union dictionary", &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: union}, nil,
			"declares 3 buffer entries, schema needs 4"},
	} {
		t.Run(test.name, func(t *testing.T) {
			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			schema := nullableSchema(test.dt)
			record := oneRowBatch(schema)
			defer record.Release()
			protocol := newProtocol(t, schema, Options{Allocator: allocator})
			data := serializeRecords(t, schema, record)
			if test.patch != nil {
				message, batch, _ := ipcBatchParts(t, data)
				test.patch(t, message, batch)
			}
			_, err := protocol.EncodeIPC(data)
			assertInvalidIPCPrefix(t, err, "arrow protocol:")
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %q, want substring %q", err, test.want)
			}
			allocator.AssertSize(t, 0)
		})
	}
}

// TestIPCMetadataAliasesAreCharged pins that custom metadata is charged per
// entry. arrow-go copies each entry, so offsets that alias one entry cost more
// than their wire bytes, in the schema, in a nested field and in a batch.
func TestIPCMetadataAliasesAreCharged(t *testing.T) {
	big := strings.Repeat("m", 512<<10)
	metadata := arrow.NewMetadata([]string{"k", "j"}, []string{big, "x"})
	longKey := arrow.NewMetadata([]string{big, "j"}, []string{"v", "x"})
	nested := nullableSchema(arrow.StructOf(arrow.Field{
		Name: "c", Type: arrow.PrimitiveTypes.Int32, Nullable: true, Metadata: longKey,
	}))
	plain := idSchema(nil)
	// The "schema" case's subtest releases ids.
	ids := idBatch(t, memory.DefaultAllocator, plain, []int32{1})
	for _, test := range []struct {
		name   string
		schema *arrow.Schema
		record arrow.RecordBatch
		vector func(t *testing.T, data []byte) (flatbuffers.Table, uint64)
	}{
		{"schema", idSchema(&metadata), ids, func(t *testing.T, data []byte) (flatbuffers.Table, uint64) {
			schema, _ := ipcTestSchemaFields(t, data)
			return schema, schemaCustomMetadataSlot
		}},
		{"nested field", nested, oneRowBatch(nested), func(t *testing.T, data []byte) (flatbuffers.Table, uint64) {
			_, fields := ipcTestSchemaFields(t, data)
			start, _ := ipcTestVector(t, fields[0], fieldChildrenSlot)
			child, err := ipcIndirectTable(fields[0].Bytes, start)
			if err != nil {
				t.Fatalf("child field: %v", err)
			}
			return child, fieldCustomMetadataSlot
		}},
		{"batch", plain, array.NewRecordBatchWithMetadata(plain, ids.Columns(), 1, metadata),
			func(t *testing.T, data []byte) (flatbuffers.Table, uint64) {
				message, _, _ := ipcBatchParts(t, data)
				return message, messageCustomMetadataSlot
			}},
	} {
		t.Run(test.name, func(t *testing.T) {
			defer test.record.Release()
			input := serializeRecords(t, test.schema, test.record)
			protocol := newProtocol(t, test.schema, Options{})
			original := estimateIPC(t, protocol, input)
			table, slot := test.vector(t, input)
			start, _ := ipcTestVector(t, table, slot)
			binary.LittleEndian.PutUint32(table.Bytes[start+4:start+8],
				binary.LittleEndian.Uint32(table.Bytes[start:start+4])-4)
			// The second entry now repeats the first: arrow-go allocates big-1
			// more bytes, and the estimate doubles its input.
			want := 2 * (int64(len(big)) - 1)
			if got := estimateIPC(t, protocol, input) - original; got != want {
				t.Fatalf("aliased metadata raised estimate by %d, want %d", got, want)
			}
		})
	}
}

// Every metadata entry is charged its key and value bytes plus
// metadataEntryOverheadBytes, as the typed path charges it, also when entries
// alias one another: arrow-go builds strings and a slice entry for each one.
func TestIPCMetadataChargesEachEntry(t *testing.T) {
	metadata := arrow.NewMetadata([]string{"a", "b", "c"}, []string{"x", "y", "z"})
	schema := idSchema(&metadata)
	record := idBatch(t, memory.DefaultAllocator, schema, []int32{1})
	defer record.Release()
	table, _ := ipcTestSchemaFields(t, serializeRecords(t, schema, record))
	want := 3 * (2 + metadataEntryOverheadBytes)
	for _, aliased := range []bool{false, true} {
		if aliased {
			start, _ := ipcTestVector(t, table, schemaCustomMetadataSlot)
			first := start + uint64(binary.LittleEndian.Uint32(table.Bytes[start:start+4]))
			for index := uint64(1); index < 3; index++ {
				ipcTestPointAt(table, start+index*4, first)
			}
		}
		total, entries, err := ipcKeyValueBytes(table, schemaCustomMetadataSlot, math.MaxInt64)
		if err != nil || total != want || entries != 3 {
			t.Fatalf("aliased=%t: ipcKeyValueBytes = (%d, %d, %v), want (%d, 3, nil)",
				aliased, total, entries, err, want)
		}
	}
}

// The schema walk charges a Timestamp time zone for each field, also for a
// field whose type table is shared with another field, as arrow-go copies the
// time zone for each field.
func TestIPCSchemaChargesTimestampTimezone(t *testing.T) {
	const timezone = "Europe/Belgrade"
	zoned := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: timezone}
	schema, fields := ipcTestSchemaFields(t, serializeRecords(t,
		nullableSchema(zoned, &arrow.TimestampType{Unit: arrow.Microsecond})))
	typeTable := func(field flatbuffers.Table) uint64 {
		position, present, err := ipcTableField(field, fieldTypeSlot, 4)
		if err != nil || !present {
			t.Fatalf("type field: present=%t err=%v", present, err)
		}
		return position
	}
	for _, aliased := range []bool{false, true} {
		want := int64(2 + len(timezone)) // names "a" and "b"
		if aliased {
			first := typeTable(fields[0])
			ipcTestPointAt(fields[1], typeTable(fields[1]),
				first+uint64(binary.LittleEndian.Uint32(fields[0].Bytes[first:first+4])))
			want += int64(len(timezone))
		}
		summary, err := summarizeIPCSchema(schema, math.MaxInt64)
		if err != nil || summary.nameBytes != want {
			t.Fatalf("aliased=%t: nameBytes = %d (%v), want %d", aliased, summary.nameBytes, err, want)
		}
	}
}

// TestIPCSchemaShapesDecodeEqual pins stream schemas whose IPC form differs
// from ours but that arrow-go decodes to the protocol schema: a dictionary in
// a dictionary's values, two fields sharing one dictionary id, and an
// extension field without its empty extension metadata entry.
func TestIPCSchemaShapesDecodeEqual(t *testing.T) {
	extension := registerTestExtension(t)
	stringDict := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	nested := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.StructOf(
		arrow.Field{Name: "child", Type: stringDict, Nullable: true},
	)}
	nameOnly := arrow.NewMetadata([]string{ipc.ExtensionTypeKeyName}, []string{extension.ExtensionName()})
	for _, test := range []struct {
		name           string
		protocol, wire *arrow.Schema
		patch          func(t *testing.T, data []byte) []byte
	}{
		{"nested dictionary", nullableSchema(nested), nil, nil},
		{"shared dictionary id", nullableSchema(stringDict, stringDict), nil, func(t *testing.T, data []byte) []byte {
			_, fields := ipcTestSchemaFields(t, data)
			ipcTestSetDictionaryID(t, fields[1], 0)
			frames := ipcTestFrames(t, data)
			if id, err := ipcID(frames[2].header); err != nil || id != 1 {
				t.Fatalf("third message has dictionary id %d (%v), want 1", id, err)
			}
			// Both fields now read the first dictionary.
			return append(data[:frames[2].start:frames[2].start], data[frames[2].end:]...)
		}},
		{"extension without empty metadata", nullableSchema(extension), arrow.NewSchema([]arrow.Field{{
			Name: "a", Type: extension.StorageType(), Nullable: true, Metadata: nameOnly,
		}}, nil), nil},
	} {
		t.Run(test.name, func(t *testing.T) {
			wire := test.wire
			if wire == nil {
				wire = test.protocol
			}
			record := oneRowBatch(wire)
			defer record.Release()
			data := serializeRecords(t, wire, record)
			if test.patch != nil {
				data = test.patch(t, data)
			}
			protocol := newProtocol(t, test.protocol, Options{})
			estimateIPC(t, protocol, data)
			if _, err := protocol.EncodeIPC(data); err != nil {
				t.Fatalf("EncodeIPC: %v", err)
			}
		})
	}
}

// TestIPCSchemaRejectsInconsistentFields pins the stream schema checks that run
// in EstimateIPCRetainedSize, before arrow-go decodes the schema: field tables or metadata vectors that alias one
// another, dictionary fields that do not pair with the protocol's, and the
// nesting limit.
func TestIPCSchemaRejectsInconsistentFields(t *testing.T) {
	int32s := arrow.PrimitiveTypes.Int32
	stringDict := &arrow.DictionaryType{IndexType: int32s, ValueType: arrow.BinaryTypes.String}
	numberDict := &arrow.DictionaryType{IndexType: int32s, ValueType: arrow.PrimitiveTypes.Int64}
	entries := func(count int) arrow.Metadata {
		keys, values := make([]string, count), make([]string, count)
		for index := range keys {
			keys[index], values[index] = fmt.Sprint(index), "v"
		}
		return arrow.NewMetadata(keys, values)
	}
	// The first field has 100 metadata entries, the 99 others one each. When
	// all share the first one's vector, the walk reads 10,000 entries, more
	// than one per 4 input bytes.
	sharedFields := make([]arrow.Field, 100)
	for index := range sharedFields {
		sharedFields[index] = arrow.Field{Name: fmt.Sprint("f", index), Type: int32s, Nullable: true, Metadata: entries(1)}
	}
	sharedFields[0].Metadata = entries(100)
	metadataFields := arrow.NewSchema(sharedFields, nil)
	for _, test := range []struct {
		name           string
		protocol, wire *arrow.Schema
		patch          func(t *testing.T, schema flatbuffers.Table, fields []flatbuffers.Table)
		want           string
	}{
		{"dropped field", nullableSchema(int32s, int32s), nil,
			func(t *testing.T, schema flatbuffers.Table, _ []flatbuffers.Table) {
				start, _ := ipcTestVector(t, schema, schemaFieldsSlot)
				binary.LittleEndian.PutUint32(schema.Bytes[start-4:start], 1)
			}, "does not exactly match"},
		{"shared metadata vector", metadataFields, nil,
			func(t *testing.T, _ flatbuffers.Table, fields []flatbuffers.Table) {
				first, _, _ := ipcTableField(fields[0], fieldCustomMetadataSlot, 4)
				vector := first + uint64(binary.LittleEndian.Uint32(fields[0].Bytes[first:first+4]))
				for _, field := range fields[1:] {
					position, _, _ := ipcTableField(field, fieldCustomMetadataSlot, 4)
					ipcTestPointAt(field, position, vector)
				}
			}, "too many field or metadata references"},
		{"fewer dictionary fields", nullableSchema(stringDict, stringDict), nullableSchema(stringDict, arrow.BinaryTypes.String),
			nil, "has 1 dictionary fields, protocol schema has 2"},
		{"more dictionary fields", nullableSchema(stringDict, arrow.BinaryTypes.String), nullableSchema(stringDict, stringDict),
			nil, "has 2 dictionary fields, protocol schema has 1"},
		{"shared id with another value type", nullableSchema(stringDict, numberDict), nil,
			func(t *testing.T, _ flatbuffers.Table, fields []flatbuffers.Table) {
				ipcTestSetDictionaryID(t, fields[1], 0)
			}, "gives dictionary id 0 two value types"},
	} {
		t.Run(test.name, func(t *testing.T) {
			wire := test.wire
			if wire == nil {
				wire = test.protocol
			}
			record := oneRowBatch(wire)
			defer record.Release()
			data := serializeRecords(t, wire, record)
			if test.patch != nil {
				schema, fields := ipcTestSchemaFields(t, data)
				test.patch(t, schema, fields)
			}
			_, err := newProtocol(t, test.protocol, Options{}).EstimateIPCRetainedSize(data)
			assertInvalidIPCPrefix(t, err, "arrow protocol:")
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %q, want substring %q", err, test.want)
			}
		})
	}

	// A field table that aliases another passes the estimate, which charges
	// each name copy, and fails the schema comparison at decode.
	aliased := arrow.NewSchema([]arrow.Field{
		{Name: "a", Type: int32s, Nullable: true}, {Name: "bb", Type: int32s, Nullable: true},
	}, nil)
	record := oneRowBatch(aliased)
	defer record.Release()
	data := serializeRecords(t, aliased, record)
	schema, fields := ipcTestSchemaFields(t, data)
	start, _ := ipcTestVector(t, schema, schemaFieldsSlot)
	ipcTestPointAt(schema, start+4, uint64(fields[0].Pos))
	protocol := newProtocol(t, aliased, Options{})
	if _, err := protocol.EstimateIPCRetainedSize(data); err != nil {
		t.Fatalf("aliased field table estimate: %v", err)
	}
	_, err := protocol.EncodeIPC(data)
	assertInvalidIPC(t, err, "arrow protocol: IPC schema does not exactly match stream schema")

	nestedType := arrow.DataType(int32s)
	for depth := 1; depth <= ipcMaxSchemaDepth+1; depth++ {
		nestedType = arrow.StructOf(arrow.Field{Name: "s", Type: nestedType, Nullable: true})
		_, err := New(nullableSchema(nestedType), Options{})
		if (err != nil) != (depth > ipcMaxSchemaDepth) {
			t.Fatalf("leaf at depth %d: New error = %v", depth, err)
		}
	}
}

// TestIPCDictionaryDemandRejectsInconsistentBatch pins that a dictionary batch
// is checked against its value type's buffer demand, and that a dictionary id
// the schema does not declare is rejected. arrow-go loads dictionaries with the
// same unchecked buffer reads it uses for RecordBatches.
func TestIPCDictionaryDemandRejectsInconsistentBatch(t *testing.T) {
	// Two dictionary fields: the writer omits id 0, so the second id is set.
	dictionaryType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	schema := nullableSchema(dictionaryType, dictionaryType)
	record := oneRowBatch(schema)
	defer record.Release()

	for _, test := range []struct {
		name  string
		patch func(t *testing.T, dictionaries []flatbuffers.Table)
		want  string
	}{
		{"short buffer vector", func(t *testing.T, dictionaries []flatbuffers.Table) {
			batch, err := ipcDictionaryRecordBatch(dictionaries[0])
			if err != nil {
				t.Fatalf("dictionary RecordBatch: %v", err)
			}
			start, _ := ipcTestVector(t, batch, recordBatchBuffersSlot)
			binary.LittleEndian.PutUint32(batch.Bytes[start-4:start], 2)
		}, "declares 2 buffer entries, schema needs 3"},
		{"unknown id", func(t *testing.T, dictionaries []flatbuffers.Table) {
			position, present, err := ipcTableField(dictionaries[1], idSlot, 8)
			if err != nil || !present {
				t.Fatalf("dictionary id: present=%t err=%v", present, err)
			}
			binary.LittleEndian.PutUint64(dictionaries[1].Bytes[position:position+8], 99)
		}, "matches no dictionary field"},
	} {
		t.Run(test.name, func(t *testing.T) {
			allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
			protocol := newProtocol(t, schema, Options{Allocator: allocator})
			data := serializeRecords(t, schema, record)
			test.patch(t, ipcTestDictionaryHeaders(t, data))
			_, err := protocol.EncodeIPC(data)
			assertInvalidIPCPrefix(t, err, "arrow protocol:")
			if !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %q, want substring %q", err, test.want)
			}
			allocator.AssertSize(t, 0)
		})
	}
}

// TestIPCBufferDemandMatchesWriter pins ipcBufferDemand against the buffer
// entries and variadic counts arrow-go's writer emits for each type. The reader
// consumes the same slots, so a mismatch means the preflight check is wrong.
func TestIPCBufferDemandMatchesWriter(t *testing.T) {
	extension := registerTestExtension(t)
	union := []arrow.Field{
		{Name: "i", Type: arrow.PrimitiveTypes.Int32},
		{Name: "s", Type: arrow.BinaryTypes.StringView},
	}
	for _, dt := range []arrow.DataType{
		arrow.Null,
		arrow.PrimitiveTypes.Int32,
		arrow.FixedWidthTypes.Boolean,
		&arrow.Decimal128Type{Precision: 10, Scale: 2},
		arrow.BinaryTypes.String,
		arrow.BinaryTypes.LargeString,
		arrow.BinaryTypes.BinaryView,
		arrow.BinaryTypes.StringView,
		&arrow.FixedSizeBinaryType{ByteWidth: 4},
		arrow.ListOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListOf(arrow.BinaryTypes.StringView),
		arrow.FixedSizeListOf(2, arrow.PrimitiveTypes.Int8),
		arrow.MapOf(arrow.BinaryTypes.String, arrow.PrimitiveTypes.Int32),
		arrow.StructOf(
			arrow.Field{Name: "a", Type: arrow.BinaryTypes.StringView},
			arrow.Field{Name: "b", Type: arrow.ListOf(arrow.BinaryTypes.String)},
		),
		arrow.SparseUnionOf(union, []int8{0, 1}),
		arrow.DenseUnionOf(union, []int8{0, 1}),
		arrow.RunEndEncodedOf(arrow.PrimitiveTypes.Int32, arrow.BinaryTypes.StringView),
		&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String},
		arrow.ListViewOf(arrow.PrimitiveTypes.Int32),
		arrow.LargeListViewOf(arrow.BinaryTypes.StringView),
		extension,
		arrow.StructOf(arrow.Field{Name: "d", Nullable: true, Type: &arrow.DictionaryType{
			IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.BinaryTypes.String,
		}}),
	} {
		t.Run(dt.String(), func(t *testing.T) {
			schema := nullableSchema(dt)
			record := oneRowBatch(schema)
			defer record.Release()
			data := serializeRecords(t, schema, record)
			_, batch, _ := ipcBatchParts(t, data)

			entries, views := ipcBufferDemand(dt, false)
			_, nodes := ipcTestVector(t, batch, recordBatchNodesSlot)
			if int64(nodes) != ipcNodes(dt) {
				t.Fatalf("field nodes = %d, demand says %d", nodes, ipcNodes(dt))
			}
			_, buffers := ipcTestVector(t, batch, recordBatchBuffersSlot)
			start, count, _, err := ipcVectorField(batch, recordBatchVariadicSlot, 8)
			if err != nil {
				t.Fatalf("variadic counts: %v", err)
			}
			var variadic int64
			for index := range count {
				variadic += int64(binary.LittleEndian.Uint64(
					batch.Bytes[start+index*8 : start+index*8+8],
				))
			}
			if int64(count) != views {
				t.Fatalf("variadic count slots = %d, demand says %d", count, views)
			}
			if int64(buffers) != entries+variadic {
				t.Fatalf("buffer entries = %d, demand says %d", buffers, entries+variadic)
			}
		})
	}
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
	want := `arrow protocol: column 0 ("id") is non-nullable but has a null`

	_, err := protocol.EncodeRecordBatch(record)
	assertInvalidIPC(t, err, want)
	_, err = protocol.EncodeIPC(serializeRecords(t, schema, record))
	assertInvalidIPC(t, err, want)
}

// A Null-type field counts nulls as arrow-rs counts them. A top-level column
// has none, also under an extension type, as dictionary values, or as list or
// fixed-size list elements. Under a struct, it is null in every slot, so a
// valid struct slot over a non-nullable Null child is rejected. Each case also
// checks that the IPC reader's Null arrays get their buffer slot, and each
// accepted case decodes both payloads.
func TestNonNullableNullTypeField(t *testing.T) {
	nullField := arrow.Field{Name: "n", Type: arrow.Null}
	structType := arrow.StructOf(nullField)
	nullStruct := func(valid ...bool) func() arrow.Array {
		return func() arrow.Array {
			builder := array.NewStructBuilder(memory.DefaultAllocator, structType)
			defer builder.Release()
			builder.AppendValues(valid)
			builder.FieldBuilder(0).(*array.NullBuilder).AppendEmptyValues(len(valid))
			return builder.NewArray()
		}
	}
	nullDictionary := func() arrow.Array {
		indices := array.NewInt8Builder(memory.DefaultAllocator)
		defer indices.Release()
		indices.AppendValues([]int8{0, 0}, nil)
		index := indices.NewArray()
		defer index.Release()
		values := array.NewNull(1)
		defer values.Release()
		return array.NewDictionaryArray(
			&arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int8, ValueType: arrow.Null}, index, values)
	}
	nullExtension := func() arrow.Array {
		storage := array.NewNull(2)
		defer storage.Release()
		return array.NewExtensionArrayWithStorage(registerNullExtension(t), storage)
	}
	// nullElements returns one list of typ with two Null-type elements.
	nullElements := func(typ arrow.DataType) func() arrow.Array {
		return func() arrow.Array {
			builder := array.NewBuilder(memory.DefaultAllocator, typ)
			defer builder.Release()
			list := builder.(array.ListLikeBuilder)
			list.Append(true)
			list.ValueBuilder().(*array.NullBuilder).AppendEmptyValues(2)
			return builder.NewArray()
		}
	}
	for _, tc := range []struct {
		name     string
		column   func() arrow.Array
		nullable bool
		list     bool
		want     string
	}{
		{name: "top-level column", column: func() arrow.Array { return array.NewNull(2) }},
		{name: "struct child under valid slots", column: nullStruct(true, true), nullable: true,
			want: `arrow protocol: column 0 ("v") field "v.n" is non-nullable but has a null`},
		{name: "struct child under null slots", column: nullStruct(false, false), nullable: true},
		{name: "list elements", column: nullElements(arrow.ListOfNonNullable(arrow.Null)), nullable: true, list: true},
		{name: "fixed-size list elements", column: nullElements(arrow.FixedSizeListOfNonNullable(2, arrow.Null)), nullable: true, list: true},
		{name: "dictionary values", column: nullDictionary},
		{name: "extension storage", column: nullExtension},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := tc.column()
			defer column.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: column.DataType(), Nullable: tc.nullable}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(column.Len()))
			defer record.Release()
			protocol := newProtocol(t, schema, Options{})
			typed, typedErr := protocol.EncodeRecordBatch(record)
			ipcPayload, ipcErr := protocol.EncodeIPC(serializeRecords(t, schema, record))
			for i, err := range []error{typedErr, ipcErr} {
				if tc.want != "" {
					assertInvalidIPC(t, err, tc.want)
					continue
				}
				if err != nil {
					t.Fatal(err)
				}
				payload := []*Payload{typed, ipcPayload}[i]
				assertPayloadMatchesRecord(t, protocol, payload, record)
				if tc.list {
					assertNullListPayload(t, protocol, payload)
				}
			}
		})
	}
}

// assertNullListPayload checks that payload decodes to one list of two
// Null-type elements whose element field stays non-nullable.
func assertNullListPayload(t *testing.T, protocol *Protocol, payload *Payload) {
	t.Helper()
	got, err := protocol.decodeIPC(payload.IPCBytes())
	if err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	defer got.Release()
	if got.NumRows() != 1 {
		t.Fatalf("rows = %d, want 1", got.NumRows())
	}
	list, ok := got.Column(0).(array.ListLike)
	if !ok {
		t.Fatalf("column type = %T, want a list", got.Column(0))
	}
	if n := list.ListValues().Len(); n != 2 {
		t.Fatalf("list elements = %d, want 2", n)
	}
	elem := list.DataType().(arrow.ListLikeType).ElemField()
	if elem.Type.ID() != arrow.NULL || elem.Nullable {
		t.Fatalf("element field = %v, want a non-nullable Null", elem)
	}
}

// nullExtensionType is a registered extension type over arrow.Null.
type nullExtensionType struct{ arrow.ExtensionBase }

func (*nullExtensionType) ExtensionName() string { return "zerobus.test.null" }
func (*nullExtensionType) Serialize() string     { return "" }
func (*nullExtensionType) Deserialize(arrow.DataType, string) (arrow.ExtensionType, error) {
	return &nullExtensionType{arrow.ExtensionBase{Storage: arrow.Null}}, nil
}
func (e *nullExtensionType) ExtensionEquals(other arrow.ExtensionType) bool {
	return other.ExtensionName() == e.ExtensionName()
}
func (*nullExtensionType) ArrayType() reflect.Type { return reflect.TypeOf(testExtensionArray{}) }

func registerNullExtension(t *testing.T) *nullExtensionType {
	t.Helper()
	extension := &nullExtensionType{arrow.ExtensionBase{Storage: arrow.Null}}
	if err := arrow.RegisterExtensionType(extension); err != nil && arrow.GetExtensionType(extension.ExtensionName()) == nil {
		t.Fatalf("register extension: %v", err)
	}
	return extension
}

// A nested non-nullable field is checked as arrow-rs checks it. A struct or
// fixed-size list child may hold a null under a null parent slot. A list,
// large list or map child may not, and a list view child is not checked.
func TestNonNullableNestedFieldRejectsNulls(t *testing.T) {
	int32s := arrow.PrimitiveTypes.Int32
	structType := arrow.StructOf(arrow.Field{Name: "a", Type: int32s})
	listType := arrow.ListOfNonNullable(int32s)
	appendInts := func(b array.Builder, valid ...bool) {
		for _, ok := range valid {
			if ok {
				b.(*array.Int32Builder).Append(1)
			} else {
				b.AppendNull()
			}
		}
	}
	// threeLists fills [1], [null], [1].
	threeLists := func(b array.Builder) {
		list := b.(array.ListLikeBuilder)
		for _, ok := range []bool{true, false, true} {
			list.Append(true)
			appendInts(list.ValueBuilder(), ok)
		}
	}
	// threeStructs fills {1}, {null}, {1}.
	threeStructs := func(b array.Builder) {
		for _, ok := range []bool{true, false, true} {
			b.(*array.StructBuilder).Append(true)
			appendInts(b.(*array.StructBuilder).FieldBuilder(0), ok)
		}
	}
	const listNull = `arrow protocol: column 0 ("v") field "v.item" is non-nullable but has a null`
	const structNull = `arrow protocol: column 0 ("v") field "v.a" is non-nullable but has a null`
	for _, tc := range []struct {
		name   string
		typ    arrow.DataType
		fill   func(array.Builder)
		column func() arrow.Array // when set, used instead of typ and fill
		slice  [2]int64           // when set, the column is sliced to [lo, hi)
		want   string
	}{
		{name: "struct child under valid slot", typ: structType, fill: func(b array.Builder) {
			b.(*array.StructBuilder).Append(true)
			b.(*array.StructBuilder).FieldBuilder(0).AppendNull()
		}, want: structNull},
		{name: "struct child under null slot", typ: structType, fill: func(b array.Builder) {
			b.(*array.StructBuilder).AppendNull() // also appends a child null
			b.(*array.StructBuilder).Append(true)
			b.(*array.StructBuilder).FieldBuilder(0).(*array.Int32Builder).Append(1)
		}},
		{name: "list item in valid slot", typ: listType, fill: func(b array.Builder) {
			b.(*array.ListBuilder).Append(true)
			b.(*array.ListBuilder).ValueBuilder().AppendNull()
		}, want: listNull},
		{name: "list item in null slot", typ: listType, fill: func(b array.Builder) {
			b.(*array.ListBuilder).Append(false)
			b.(*array.ListBuilder).ValueBuilder().AppendNull()
			b.(*array.ListBuilder).Append(true)
			b.(*array.ListBuilder).ValueBuilder().(*array.Int32Builder).Append(1)
		}, want: listNull},
		{name: "sliced struct with the null", typ: structType, fill: threeStructs, slice: [2]int64{1, 3}, want: structNull},
		{name: "sliced struct without the null", typ: structType, fill: threeStructs, slice: [2]int64{2, 3}},
		{name: "sliced list with the null", typ: listType, fill: threeLists, slice: [2]int64{1, 3}, want: listNull},
		{name: "sliced list without the null", typ: listType, fill: threeLists, slice: [2]int64{2, 3}},
		{name: "large list item in valid slot", typ: arrow.LargeListOfNonNullable(int32s), fill: threeLists, want: listNull},
		{name: "fixed-size list item in valid slot", typ: arrow.FixedSizeListOfNonNullable(1, int32s), fill: threeLists, want: listNull},
		{name: "fixed-size list item in null slot", typ: arrow.FixedSizeListOfNonNullable(1, int32s), fill: func(b array.Builder) {
			b.(*array.FixedSizeListBuilder).AppendNull() // also appends a child null
			b.(*array.FixedSizeListBuilder).Append(true)
			appendInts(b.(*array.FixedSizeListBuilder).ValueBuilder(), true)
		}},
		// arrow-go cannot build a map with a null key (NewMapData panics), so a
		// non-nullable map value takes its place.
		{name: "map with a null non-nullable value", column: mapWithNullValue,
			want: `arrow protocol: column 0 ("v") field "v.entries.value" is non-nullable but has a null`},
		{name: "overlapping list views with a null", column: overlappingListViews, want: ""},
		// arrow-rs checks each level only against its immediate parent, so a
		// null parent slot does not hide a grandchild null.
		{name: "struct in struct under a null outer slot", column: nestedStructUnderNullSlot,
			want: `arrow protocol: column 0 ("v") field "v.s.b" is non-nullable but has a null`},
		{name: "list in struct under a null struct slot", column: listUnderNullStructSlot,
			want: `arrow protocol: column 0 ("v") field "v.l.item" is non-nullable but has a null`},
		{name: "list offsets that fall", column: fallingListOffsets,
			want: `arrow protocol: column 0 ("v"): field "v" has list offset 1 below the offset 2 before it`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var column arrow.Array
			if tc.column != nil {
				column = tc.column()
			} else {
				builder := array.NewBuilder(memory.DefaultAllocator, tc.typ)
				defer builder.Release()
				tc.fill(builder)
				column = builder.NewArray()
			}
			if tc.slice != [2]int64{} {
				sliced := array.NewSlice(column, tc.slice[0], tc.slice[1])
				column.Release()
				column = sliced
			}
			defer column.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: column.DataType(), Nullable: true}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(column.Len()))
			defer record.Release()
			protocol := newProtocol(t, schema, Options{})
			input := serializeRecords(t, schema, record)
			_, typedErr := protocol.EncodeRecordBatch(record)
			_, ipcErr := protocol.EncodeIPC(input)
			for _, err := range []error{typedErr, ipcErr} {
				if tc.want == "" && err != nil {
					t.Fatal(err)
				} else if tc.want != "" {
					assertInvalidIPC(t, err, tc.want)
				}
			}
		})
	}
}

// nullInt32Data returns one null int32 slot.
func nullInt32Data() arrow.ArrayData {
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.AppendNull()
	values := builder.NewArray()
	defer values.Release()
	values.Data().Retain()
	return values.Data()
}

// nullSlotStruct returns one struct slot that is null, over child.
func nullSlotStruct(field arrow.Field, child arrow.ArrayData) arrow.Array {
	defer child.Release()
	data := array.NewData(arrow.StructOf(field), 1,
		[]*memory.Buffer{memory.NewBufferBytes([]byte{0})}, []arrow.ArrayData{child}, 1, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

// nestedStructUnderNullSlot returns struct<s: struct<b: int32 not null>> with
// the outer slot null, the inner slot valid and b null. arrow-go builders
// cannot build it; IPC from other writers can.
func nestedStructUnderNullSlot() arrow.Array {
	b := arrow.Field{Name: "b", Type: arrow.PrimitiveTypes.Int32}
	bData := nullInt32Data()
	defer bData.Release()
	inner := array.NewData(arrow.StructOf(b), 1, []*memory.Buffer{nil}, []arrow.ArrayData{bData}, 0, 0)
	return nullSlotStruct(arrow.Field{Name: "s", Type: inner.DataType(), Nullable: true}, inner)
}

// listUnderNullStructSlot returns struct<l: list<int32 not null>> with the
// struct slot null over the list [null].
func listUnderNullStructSlot() arrow.Array {
	return nullSlotStruct(arrow.Field{Name: "l", Type: arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int32), Nullable: true},
		listData([]int32{0, 1}, true))
}

// A validity bitmap shorter than its node is rejected when the field or a child
// is non-nullable, for a typed batch and for IPC, and not read as valid past its
// end, where slot 12 holds a null.
func TestShortValidityBitmap(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: arrow.PrimitiveTypes.Int32}}, nil)
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	for index := range 16 {
		if index == 12 {
			builder.AppendNull()
		} else {
			builder.Append(1)
		}
	}
	column := builder.NewArray()
	defer column.Release()
	buffers := column.Data().Buffers()
	short := array.NewData(column.DataType(), 16,
		[]*memory.Buffer{memory.NewBufferBytes(buffers[0].Bytes()[:1]), buffers[1]}, nil, 1, 0)
	defer short.Release()
	shortColumn := array.MakeFromData(short)
	defer shortColumn.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{shortColumn}, 16)
	defer record.Release()
	full := array.NewRecordBatch(schema, []arrow.Array{column}, 16)
	defer full.Release()
	input := serializeRecords(t, schema, full)
	_, batch, _ := ipcBatchParts(t, input)
	start, _ := ipcTestVector(t, batch, recordBatchBuffersSlot)
	binary.LittleEndian.PutUint64(batch.Bytes[start+8:start+16], 1) // the bitmap length
	protocol := newProtocol(t, schema, Options{})
	_, typedErr := protocol.EncodeRecordBatch(record)
	_, ipcErr := protocol.EncodeIPC(input)
	for _, err := range []error{typedErr, ipcErr} {
		assertInvalidIPC(t, err,
			`arrow protocol: column 0 ("v"): field "v" has a validity bitmap of 1 bytes for 16 slots`)
	}
}

// The bitmap check counts the slice offset: a one-slot child at offset 8 needs
// a second bitmap byte, and at offset 7 the one byte is enough. The child sits
// under a null struct slot, so only the bitmap check can reject it.
func TestShortValidityBitmapAtOffset(t *testing.T) {
	for _, tc := range []struct {
		name   string
		offset int
		want   string
	}{
		{name: "past the bitmap", offset: 8,
			want: `arrow protocol: column 0 ("s"): field "s.v" has a validity bitmap of 1 bytes for 9 slots`},
		{name: "exact fit", offset: 7},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := arrow.Field{Name: "v", Type: arrow.PrimitiveTypes.Int32}
			values := memory.NewBufferBytes(make([]byte, 4*(tc.offset+1)))
			child := array.NewData(v.Type, 1,
				[]*memory.Buffer{memory.NewBufferBytes([]byte{0}), values}, nil, 1, tc.offset)
			column := nullSlotStruct(v, child)
			defer column.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "s", Type: column.DataType(), Nullable: true}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
			defer record.Release()
			protocol := newProtocol(t, schema, Options{})
			payload, err := protocol.EncodeRecordBatch(record)
			if tc.want != "" {
				assertInvalidIPC(t, err, tc.want)
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if payload.UnitCount() != 1 {
				t.Fatalf("UnitCount = %d, want 1", payload.UnitCount())
			}
		})
	}
}

// A null count with no validity bitmap is rejected at each level of the null
// walk, not read as all valid.
func TestMissingValidityBitmap(t *testing.T) {
	int32s := arrow.PrimitiveTypes.Int32
	nonNullable := arrow.Field{Name: "a", Type: int32s}
	// nested returns one valid slot of typ over child.
	nested := func(typ arrow.DataType, child arrow.ArrayData, buffers ...*memory.Buffer) func() arrow.Array {
		return func() arrow.Array {
			defer child.Release()
			data := array.NewData(typ, 1, append([]*memory.Buffer{nil}, buffers...),
				[]arrow.ArrayData{child}, 0, 0)
			defer data.Release()
			return array.MakeFromData(data)
		}
	}
	offsets32 := memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1}))
	offsets64 := memory.NewBufferBytes(arrow.Int64Traits.CastToBytes([]int64{0, 1}))
	mapType := arrow.MapOfFields(arrow.Field{Name: "key", Type: int32s}, arrow.Field{Name: "value", Type: int32s})
	entries := func() arrow.ArrayData {
		key := noBitmapInt32(0)
		defer key.Release()
		value := noBitmapInt32(1)
		defer value.Release()
		return array.NewData(mapType.Elem(), 1, []*memory.Buffer{nil},
			[]arrow.ArrayData{key, value}, 0, 0)
	}
	for _, tc := range []struct {
		name     string
		column   func() arrow.Array
		nullable bool
		want     string
	}{
		{name: "column", column: func() arrow.Array {
			data := noBitmapInt32(1)
			defer data.Release()
			return array.MakeFromData(data)
		}, want: `arrow protocol: column 0 ("v"): field "v" has a null count of 1 and no validity bitmap`},
		{name: "struct child", column: nested(arrow.StructOf(nonNullable), noBitmapInt32(1)), nullable: true,
			want: `arrow protocol: column 0 ("v"): field "v.a" has a null count of 1 and no validity bitmap`},
		{name: "struct over a non-nullable child", column: func() arrow.Array {
			child := noBitmapInt32(0)
			defer child.Release()
			data := array.NewData(arrow.StructOf(nonNullable), 1, []*memory.Buffer{nil},
				[]arrow.ArrayData{child}, 1, 0)
			defer data.Release()
			return array.MakeFromData(data)
		}, nullable: true,
			want: `arrow protocol: column 0 ("v"): field "v" has a null count of 1 and no validity bitmap`},
		{name: "list item", column: nested(arrow.ListOfNonNullable(int32s), noBitmapInt32(1), offsets32),
			nullable: true,
			want:     `arrow protocol: column 0 ("v"): field "v.item" has a null count of 1 and no validity bitmap`},
		{name: "large list item", column: nested(arrow.LargeListOfNonNullable(int32s), noBitmapInt32(1), offsets64),
			nullable: true,
			want:     `arrow protocol: column 0 ("v"): field "v.item" has a null count of 1 and no validity bitmap`},
		{name: "fixed-size list item", column: nested(arrow.FixedSizeListOfNonNullable(1, int32s), noBitmapInt32(1)),
			nullable: true,
			want:     `arrow protocol: column 0 ("v"): field "v.item" has a null count of 1 and no validity bitmap`},
		{name: "map value", column: nested(mapType, entries(), offsets32), nullable: true,
			want: `arrow protocol: column 0 ("v"): field "v.entries.value" has a null count of 1 and no validity bitmap`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			column := tc.column()
			defer column.Release()
			schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: column.DataType(), Nullable: tc.nullable}}, nil)
			record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
			defer record.Release()
			_, err := newProtocol(t, schema, Options{}).EncodeRecordBatch(record)
			assertInvalidIPC(t, err, tc.want)
		})
	}
}

// noBitmapInt32 returns one int32 slot with null count nulls and no validity
// bitmap.
func noBitmapInt32(nulls int) arrow.ArrayData {
	return array.NewData(arrow.PrimitiveTypes.Int32, 1,
		[]*memory.Buffer{nil, memory.NewBufferBytes(make([]byte, 4))}, nil, nulls, 0)
}

// A list that declares more rows than its offsets hold is rejected, not a
// panic, also when (rows+1)*4 wraps to a small byte count.
func TestListOffsetsShorterThanDeclaredLength(t *testing.T) {
	short := listData([]int32{0, 1}, false)
	defer short.Release()
	// On 64-bit builds, (rows+1)*4 wraps int64.
	rows := math.MaxInt/4 + 1
	data := array.NewData(short.DataType(), rows, short.Buffers(), short.Children(), 0, 0)
	defer data.Release()
	// The null walk skips offsets it cannot read.
	if _, _, ok, err := listChildRange(data.DataType(), data, 0, int64(rows), "v"); ok || err != nil {
		t.Fatalf("listChildRange = ok %v, error %v; want ok false and no error", ok, err)
	}
	column := array.MakeFromData(data)
	defer column.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "v", Type: column.DataType(), Nullable: true}}, nil)
	record := array.NewRecordBatch(schema, []arrow.Array{column}, int64(rows))
	defer record.Release()
	// A later check rejects them; which one is not pinned here.
	if _, err := newProtocol(t, schema, Options{}).EncodeRecordBatch(record); err == nil {
		t.Fatal("EncodeRecordBatch accepted list offsets shorter than the declared length")
	}
}

// fallingListOffsets returns list<int32 not null> with offsets 0, 2, 1, 3.
func fallingListOffsets() arrow.Array {
	data := listData([]int32{0, 2, 1, 3}, false)
	defer data.Release()
	return array.MakeFromData(data)
}

// listData returns list<int32 not null> data with offsets over as many int32
// values as the last offset; the first value is null when null is set.
func listData(offsets []int32, null bool) arrow.ArrayData {
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	for index := range offsets[len(offsets)-1] {
		if null && index == 0 {
			builder.AppendNull()
		} else {
			builder.Append(1)
		}
	}
	values := builder.NewArray()
	defer values.Release()
	return array.NewData(arrow.ListOfNonNullable(arrow.PrimitiveTypes.Int32), len(offsets)-1,
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets))},
		[]arrow.ArrayData{values.Data()}, 0, 0)
}

// mapWithNullValue returns one map entry {1: null} whose value field is
// non-nullable. MapBuilder refuses that null, so the array is built by hand.
func mapWithNullValue() arrow.Array {
	int32s := arrow.PrimitiveTypes.Int32
	typ := arrow.MapOfFields(arrow.Field{Name: "key", Type: int32s}, arrow.Field{Name: "value", Type: int32s})
	keys := array.NewInt32Builder(memory.DefaultAllocator)
	defer keys.Release()
	keys.Append(1)
	key := keys.NewArray()
	defer key.Release()
	values := array.NewInt32Builder(memory.DefaultAllocator)
	defer values.Release()
	values.AppendNull()
	value := values.NewArray()
	defer value.Release()
	entries := array.NewData(typ.Elem(), 1, []*memory.Buffer{nil},
		[]arrow.ArrayData{key.Data(), value.Data()}, 0, 0)
	defer entries.Release()
	data := array.NewData(typ, 1,
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes([]int32{0, 1}))},
		[]arrow.ArrayData{entries}, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

// overlappingListViews returns 10,000 list views that all select the same
// 10,000 child slots, one of them null. arrow-rs does not check list view
// children, so neither does the encoder; a check would walk 10^8 slots.
func overlappingListViews() arrow.Array {
	const rows = 10_000
	values := array.NewInt32Builder(memory.DefaultAllocator)
	defer values.Release()
	for i := range rows {
		if i == rows/2 {
			values.AppendNull()
		} else {
			values.Append(int32(i))
		}
	}
	child := values.NewArray()
	defer child.Release()
	offsets := make([]int32, rows)
	sizes := make([]int32, rows)
	for i := range sizes {
		sizes[i] = rows
	}
	data := array.NewData(arrow.ListViewOfNonNullable(arrow.PrimitiveTypes.Int32), rows,
		[]*memory.Buffer{nil, memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(offsets)),
			memory.NewBufferBytes(arrow.Int32Traits.CastToBytes(sizes))},
		[]arrow.ArrayData{child.Data()}, 0, 0)
	defer data.Release()
	return array.MakeFromData(data)
}

// ipcTestShortenName renames every schema field named from to the shorter to,
// in place: the string length shrinks and the rest of its bytes stay padding.
func ipcTestShortenName(t *testing.T, data []byte, from, to string) {
	t.Helper()
	schema := ipcTestFrames(t, data)[0].header
	start, count := ipcTestVector(t, schema, schemaFieldsSlot)
	renamed := 0
	err := walkIPCFields(schema.Bytes, start, count, 0, func(field flatbuffers.Table) error {
		position, present, err := ipcTableField(field, fieldNameSlot, 4)
		if err != nil || !present {
			return err
		}
		str := position + uint64(binary.LittleEndian.Uint32(field.Bytes[position:]))
		if string(field.Bytes[str+4:str+4+uint64(binary.LittleEndian.Uint32(field.Bytes[str:]))]) != from {
			return nil
		}
		binary.LittleEndian.PutUint32(field.Bytes[str:], uint32(len(to)))
		copy(field.Bytes[str+4:], to)
		field.Bytes[str+4+uint64(len(to))] = 0
		renamed++
		return nil
	})
	if err != nil || renamed == 0 {
		t.Fatalf("rename %q: renamed %d fields, err %v", from, renamed, err)
	}
}

// arrow-go ignores list and fixed-size list child names when it compares
// types, and its IPC reader renames map children, so IPC with other child
// names is accepted. arrow-go compares large list child names, so a large list
// still needs the stream's child name.
func TestIPCAcceptsOtherNestedChildNames(t *testing.T) {
	int32s := arrow.PrimitiveTypes.Int32
	element := arrow.Field{Name: "element", Type: int32s, Nullable: true}
	for _, tc := range []struct {
		name           string
		protocol, wire arrow.DataType
		rename         [][2]string
	}{
		{name: "list child element", protocol: arrow.ListOf(int32s), wire: arrow.ListOfField(element)},
		{name: "fixed-size list child element", protocol: arrow.FixedSizeListOf(2, int32s), wire: arrow.FixedSizeListOfField(2, element)},
		{name: "map child names", protocol: arrow.MapOf(int32s, int32s), wire: arrow.MapOf(int32s, int32s),
			rename: [][2]string{{"entries", "kv"}, {"value", "v"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			protocolSchema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: tc.protocol, Nullable: true}}, nil)
			wireSchema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: tc.wire, Nullable: true}}, nil)
			record := oneRowBatch(wireSchema)
			defer record.Release()
			data := serializeRecords(t, wireSchema, record)
			for _, r := range tc.rename {
				ipcTestShortenName(t, data, r[0], r[1])
			}
			protocol := newProtocol(t, protocolSchema, Options{})
			if _, err := protocol.EstimateIPCRetainedSize(data); err != nil {
				t.Fatalf("EstimateIPCRetainedSize: %v", err)
			}
			encodeIPC(t, protocol, data)
		})
	}
}

// extraColumnBatch returns the stream schema but one more column than it has
// fields, as a caller's own RecordBatch implementation can.
type extraColumnBatch struct {
	arrow.RecordBatch
	extra arrow.Array
}

func (b extraColumnBatch) Columns() []arrow.Array {
	return append(append([]arrow.Array{}, b.RecordBatch.Columns()...), b.extra)
}

func TestRecordBatchRejectsExtraColumns(t *testing.T) {
	schema := idSchema(nil)
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	defer builder.Release()
	builder.Append(1)
	column := builder.NewArray()
	defer column.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, 1)
	defer record.Release()
	protocol := newProtocol(t, schema, Options{})
	_, err := protocol.EncodeRecordBatch(extraColumnBatch{RecordBatch: record, extra: column})
	assertInvalidIPC(t, err, "arrow protocol: RecordBatch column count 2 does not match schema field count 1")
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

func TestCompressedDictionaryIPCChargesDictionaryBatch(t *testing.T) {
	const (
		rows       = 4_096
		distinct   = 64
		valueBytes = 16 * 1024
		valueTotal = int64(distinct) * valueBytes
	)
	schema, record := dictionaryBatch(t, memory.DefaultAllocator, rows, distinct, valueBytes)
	defer record.Release()
	protocol := newProtocol(t, schema, Options{})

	input := serializeRecordsWithOptions(t, schema, []ipc.Option{ipc.WithLZ4()}, record)
	estimate := estimateIPC(t, protocol, input)
	if estimate < valueTotal {
		t.Fatalf("estimate %d is below dictionary bytes %d", estimate, valueTotal)
	}
	payload := encodeIPC(t, protocol, input)
	assertEstimateCoversPayload(t, estimate, payload)
	assertPayloadMatchesRecord(t, protocol, payload, record)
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
	payload, err := protocol.payloadFromCanonicalIPC(canonical, 1)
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
	dictionaryType := &arrow.DictionaryType{
		IndexType: arrow.PrimitiveTypes.Int8,
		ValueType: arrow.BinaryTypes.String,
	}
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "category", Type: dictionaryType, Nullable: false,
	}}, nil)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	dictionaryType.ValueType = arrow.BinaryTypes.Binary
	owned := protocol.schema.Field(0).Type.(*arrow.DictionaryType)
	if owned.ValueType.ID() != arrow.STRING {
		t.Fatalf("owned dictionary value type = %v, want string", owned.ValueType)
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
