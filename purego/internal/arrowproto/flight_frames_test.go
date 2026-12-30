package arrowproto

import (
	"io"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"google.golang.org/protobuf/proto"
)

type flightFrameReader struct {
	frames []*flight.FlightData
	index  int
}

func (r *flightFrameReader) Recv() (*flight.FlightData, error) {
	if r.index == len(r.frames) {
		return nil, io.EOF
	}
	frame := proto.Clone(r.frames[r.index]).(*flight.FlightData)
	r.index++
	return frame, nil
}

func TestFlightChunkSearchScalesWithBoundedProbes(t *testing.T) {
	calls := 0
	rows, err := searchChunkRows(100, 25, func(candidate int64) (int, error) {
		calls++
		return int(candidate * 100_000), nil
	}, &chunkSearch{bytesPerRow: 100_000})
	if err != nil {
		t.Fatalf("searchChunkRows: %v", err)
	}
	if rows != 20 {
		t.Fatalf("rows = %d, want a measured prefix near the target", rows)
	}
	if calls != 2 {
		t.Fatalf("measure calls = %d, want 2 scaled probes", calls)
	}

	calls = 0
	rows, err = searchChunkRows(1_000_000, 1_000, func(int64) (int, error) {
		calls++
		return 1_024, nil
	}, &chunkSearch{bytesPerRow: 1})
	if err != nil || rows != 1_000_000 || calls > 3 {
		t.Fatalf("compressed batch: rows=%d probes=%d error=%v, want all rows in <=3 probes",
			rows, calls, err)
	}

	rows, err = searchChunkRows(1, 1, func(int64) (int, error) {
		return TargetFlightDataBytes + 1, nil
	}, &chunkSearch{bytesPerRow: 1})
	if err != nil || rows != 1 {
		t.Fatalf("oversized single row: rows=%d error=%v, want one row without error", rows, err)
	}

	_, err = searchChunkRows(0, 1, func(int64) (int, error) {
		t.Fatal("empty input called the size measurement")
		return 0, nil
	}, &chunkSearch{bytesPerRow: 1})
	if err == nil || err.Error() != "arrow protocol: no rows remain for Flight chunk" {
		t.Fatalf("empty chunk error = %v", err)
	}
}

func TestFlightFramesUseMeasuredProtoSizeAndSequentialOffsets(t *testing.T) {
	const rows = 10_500
	schema, record := binaryBatch(t, memory.DefaultAllocator, rows, 256)
	defer record.Release()
	for _, test := range []struct {
		name        string
		compression Compression
	}{
		{name: "none", compression: CompressionNone},
		{name: "lz4", compression: CompressionLZ4},
		{name: "zstd", compression: CompressionZstd},
	} {
		t.Run(test.name, func(t *testing.T) {
			protocol, err := New(schema, Options{Compression: test.compression})
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			payload, err := protocol.EncodeRecordBatch(record)
			if err != nil {
				t.Fatalf("EncodeRecordBatch: %v", err)
			}
			if test.compression == CompressionNone && len(payload.chunkRows) < 2 {
				t.Fatalf("planned chunks = %d, want multiple frames", len(payload.chunkRows))
			}

			frames, nextOffset, err := protocol.EncodeFlightData(payload, 7)
			if err != nil {
				t.Fatalf("EncodeFlightData: %v", err)
			}
			if len(frames) != len(payload.chunkRows) {
				t.Fatalf("frame count = %d, plan has %d chunks", len(frames), len(payload.chunkRows))
			}
			if nextOffset != 7+int64(len(frames)) {
				t.Fatalf("next offset = %d, want %d", nextOffset, 7+len(frames))
			}
			for index, frame := range frames {
				if size := proto.Size(frame); size > TargetFlightDataBytes {
					t.Fatalf("frame %d size = %d, exceeds %d", index, size, TargetFlightDataBytes)
				}
				if kind, err := flightMessageType(frame); err != nil || kind != ipc.MessageRecordBatch {
					t.Fatalf("frame %d type = %v, error = %v, want RecordBatch", index, kind, err)
				}
				metadata, err := ParseFlightBatchMetadata(frame.GetAppMetadata())
				if err != nil {
					t.Fatalf("frame %d metadata: %v", index, err)
				}
				if want := int64(7 + index); metadata.OffsetID != want {
					t.Fatalf("frame %d offset = %d, want %d", index, metadata.OffsetID, want)
				}
			}

			readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
			reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames})
			if err != nil {
				t.Fatalf("NewRecordReader: %v", err)
			}
			defer reader.Release()
			row := 0
			wantValue := strings.Repeat("x", 256)
			for reader.Next() {
				batch := reader.RecordBatch()
				ids, ok := batch.Column(0).(*array.Int32)
				if !ok {
					t.Fatalf("first Flight column = %T, want *array.Int32", batch.Column(0))
				}
				values, ok := batch.Column(1).(*array.String)
				if !ok {
					t.Fatalf("second Flight column = %T, want *array.String", batch.Column(1))
				}
				for index := 0; int64(index) < batch.NumRows(); index++ {
					if ids.Value(index) != int32(row) {
						t.Fatalf("decoded row %d id = %d", row, ids.Value(index))
					}
					if values.Value(index) != wantValue {
						t.Fatalf("decoded row %d string length = %d, want %d",
							row, len(values.Value(index)), len(wantValue))
					}
					row++
				}
			}
			if err := reader.Err(); err != nil {
				t.Fatalf("read Flight frames: %v", err)
			}
			if row != rows {
				t.Fatalf("decoded Flight rows = %d, want %d", row, rows)
			}
		})
	}
}

func TestFlightDictionaryFieldsAreRejectedAtCreation(t *testing.T) {
	schema, record := dictionaryBatch(t, memory.DefaultAllocator, 16, 4, 8)
	defer record.Release()
	_, err := New(schema, Options{})
	want := "arrow protocol: dictionary fields are not supported by Flight encoding"
	if err == nil || err.Error() != want {
		t.Fatalf("New error = %v, want %q", err, want)
	}
}

func TestFlightViewChunksCompactOutOfLineData(t *testing.T) {
	const (
		rows       = 8
		valueBytes = 512 * 1024
	)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "value", Type: arrow.BinaryTypes.StringView, Nullable: false,
	}}, nil)
	value := strings.Repeat("v", valueBytes)
	builder := array.NewStringViewBuilder(memory.DefaultAllocator)
	for range rows {
		builder.Append(value)
	}
	column := builder.NewArray()
	builder.Release()
	record := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	column.Release()
	defer record.Release()

	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	if len(payload.chunkRows) < 2 {
		t.Fatalf("planned chunks = %d, want a split view payload", len(payload.chunkRows))
	}
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	for index, frame := range frames {
		if size := proto.Size(frame); size > TargetFlightDataBytes {
			t.Fatalf("frame %d size = %d, exceeds split target", index, size)
		}
	}
	readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames})
	if err != nil {
		t.Fatalf("NewRecordReader: %v", err)
	}
	defer reader.Release()
	decodedRows := 0
	for reader.Next() {
		values, ok := reader.RecordBatch().Column(0).(*array.StringView)
		if !ok {
			t.Fatalf("Flight view column = %T, want *array.StringView", reader.RecordBatch().Column(0))
		}
		for row := 0; row < values.Len(); row++ {
			if values.Value(row) != value {
				t.Fatalf("decoded view row %d has length %d, want %d",
					decodedRows, len(values.Value(row)), valueBytes)
			}
			decodedRows++
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read Flight view frames: %v", err)
	}
	if decodedRows != rows {
		t.Fatalf("decoded rows = %d, want %d", decodedRows, rows)
	}
}

func TestFlightDenseUnionFieldsAreRejectedAtCreation(t *testing.T) {
	unionType := arrow.DenseUnionOf(
		[]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}},
		[]arrow.UnionTypeCode{0},
	)
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: unionType}}, nil)
	_, err := New(schema, Options{})
	want := "arrow protocol: dense union fields are not supported by Flight encoding"
	if err == nil || err.Error() != want {
		t.Fatalf("New error = %v, want %q", err, want)
	}
}

func TestFlightOversizedSingleRowIsSentAlone(t *testing.T) {
	const valueBytes = 3 * 1024 * 1024
	schema, record := binaryBatch(t, memory.DefaultAllocator, 1, valueBytes)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	frames, nextOffset, err := protocol.EncodeFlightData(payload, 12)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	if len(frames) != 1 || nextOffset != 13 {
		t.Fatalf("frames=%d nextOffset=%d, want one record and offset 13", len(frames), nextOffset)
	}
	if size := proto.Size(frames[0]); size <= TargetFlightDataBytes {
		t.Fatalf("frame size = %d, want one oversized row above target %d",
			size, TargetFlightDataBytes)
	}
	readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames})
	if err != nil {
		t.Fatalf("NewRecordReader: %v", err)
	}
	defer reader.Release()
	if !reader.Next() {
		t.Fatalf("read oversized Flight row: %v", reader.Err())
	}
	values, ok := reader.RecordBatch().Column(1).(*array.String)
	if !ok {
		t.Fatalf("oversized value column = %T, want *array.String", reader.RecordBatch().Column(1))
	}
	if len(values.Value(0)) != valueBytes {
		t.Fatalf("oversized value length = %d, want %d bytes", len(values.Value(0)), valueBytes)
	}
}

func TestFlightOversizedSchemaIsAllowedAboveSplitTarget(t *testing.T) {
	metadata := arrow.NewMetadata(
		[]string{"padding"},
		[]string{strings.Repeat("m", 3*1024*1024)},
	)
	schema := arrow.NewSchema([]arrow.Field{{
		Name: "id", Type: arrow.PrimitiveTypes.Int32, Nullable: false,
	}}, &metadata)
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New with oversized schema: %v", err)
	}
	frame := protocol.SchemaFlightData()
	if size := proto.Size(frame); size <= TargetFlightDataBytes {
		t.Fatalf("schema frame size = %d, want above split target %d",
			size, TargetFlightDataBytes)
	}
}

func TestFlightSliceAndEncodeIPCPayloadRoundTrip(t *testing.T) {
	const rows = 10_500
	schema, record := binaryBatch(t, memory.DefaultAllocator, rows, 128)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	input := serializeRecords(t, schema, record)
	payload, err := protocol.EncodeIPC(input)
	if err != nil {
		t.Fatalf("EncodeIPC: %v", err)
	}
	frames, _, err := protocol.EncodeFlightData(payload, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData for EncodeIPC payload: %v", err)
	}
	readerFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, frames...)
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: readerFrames})
	if err != nil {
		t.Fatalf("NewRecordReader for EncodeIPC payload: %v", err)
	}
	defer reader.Release()
	decodedRows := 0
	for reader.Next() {
		batch := reader.RecordBatch()
		ids, idOK := batch.Column(0).(*array.Int32)
		values, valueOK := batch.Column(1).(*array.String)
		if !idOK || !valueOK {
			t.Fatalf("decoded columns = %T, %T", batch.Column(0), batch.Column(1))
		}
		for row := 0; int64(row) < batch.NumRows(); row++ {
			if ids.Value(row) != int32(decodedRows) || len(values.Value(row)) != 128 {
				t.Fatalf("decoded IPC row %d is incorrect", decodedRows)
			}
			decodedRows++
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read EncodeIPC Flight frames: %v", err)
	}
	if decodedRows != rows {
		t.Fatalf("decoded rows = %d, want %d", decodedRows, rows)
	}

	sliced, err := protocol.Slice(payload, uint64(payload.chunkRows[0]/2))
	if err != nil {
		t.Fatalf("Slice inside first chunk: %v", err)
	}
	if sliced.UnitCount() != rows-uint64(payload.chunkRows[0]/2) {
		t.Fatalf("sliced rows = %d, want %d", sliced.UnitCount(), rows-uint64(payload.chunkRows[0]/2))
	}
	suffixFrames, _, err := protocol.EncodeFlightData(sliced, 0)
	if err != nil {
		t.Fatalf("EncodeFlightData for sliced suffix: %v", err)
	}
	suffixReaderFrames := append([]*flight.FlightData{protocol.SchemaFlightData()}, suffixFrames...)
	suffixReader, err := flight.NewRecordReader(&flightFrameReader{frames: suffixReaderFrames})
	if err != nil {
		t.Fatalf("NewRecordReader for sliced suffix: %v", err)
	}
	defer suffixReader.Release()
	if !suffixReader.Next() {
		t.Fatalf("read sliced suffix: %v", suffixReader.Err())
	}
	firstID, ok := suffixReader.RecordBatch().Column(0).(*array.Int32)
	if !ok || firstID.Value(0) != int32(payload.chunkRows[0]/2) {
		t.Fatalf("first sliced ID = %v, want %d", firstID, payload.chunkRows[0]/2)
	}
}

func TestFlightFrameErrorsArePinned(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	_, _, err = protocol.EncodeFlightData(nil, 0)
	if err == nil || err.Error() != "arrow protocol: payload is nil" {
		t.Fatalf("nil payload error = %v", err)
	}
	_, _, err = protocol.EncodeFlightData(nil, -1)
	if err == nil || err.Error() != "arrow protocol: Flight frame offset must be non-negative, got -1" {
		t.Fatalf("negative offset error = %v", err)
	}

	// A malformed data frame exercises the terminal emitter path without a server.
	emitter := &flightFrameEmitter{wantSchema: true}
	if err := emitter.Send(&flight.FlightData{}); err == nil ||
		err.Error() != "arrow protocol: Flight frame has no IPC header" {
		t.Fatalf("malformed frame error = %v", err)
	}
}

func TestFlightChunkPlannerRejectsEmptyPayload(t *testing.T) {
	protocol, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	empty := idBatch(t, memory.DefaultAllocator, protocol.schema, nil)
	defer empty.Release()
	if _, err := protocol.planChunks(empty, 0); err == nil ||
		err.Error() != "arrow protocol: Flight chunk input must contain at least one row" {
		t.Fatalf("empty batch chunk error = %v", err)
	}
}
