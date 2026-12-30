package arrowproto

import (
	"io"
	"testing"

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

func TestFlightChunkSearchUsesMeasuredBoundaries(t *testing.T) {
	search := &chunkSearch{bytesPerRow: 1}
	calls := 0
	rows, err := searchChunkRows(2, 1, func(candidate int64) (int, error) {
		calls++
		if candidate == 1 {
			return TargetFlightDataBytes, nil
		}
		return TargetFlightDataBytes + 1, nil
	}, search)
	if err != nil {
		t.Fatalf("searchChunkRows at exact limit: %v", err)
	}
	if rows != 1 {
		t.Fatalf("rows = %d, want 1 at exact size boundary", rows)
	}
	if calls != 2 {
		t.Fatalf("measure calls = %d, want 2", calls)
	}

	_, err = searchChunkRows(1, 1, func(int64) (int, error) {
		return TargetFlightDataBytes + 1, nil
	}, &chunkSearch{bytesPerRow: 1})
	want := "arrow protocol: one-row FlightData is 2097153 bytes, exceeds 2097152-byte target"
	if err == nil || err.Error() != want {
		t.Fatalf("one-row over-limit error = %v, want %q", err, want)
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
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	if len(payload.chunkRows) < 2 {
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
	var got []int32
	for reader.Next() {
		column, ok := reader.RecordBatch().Column(0).(*array.Int32)
		if !ok {
			t.Fatalf("first Flight column = %T, want *array.Int32", reader.RecordBatch().Column(0))
		}
		got = append(got, column.Int32Values()...)
	}
	if err := reader.Err(); err != nil {
		t.Fatalf("read Flight frames: %v", err)
	}
	if len(got) != rows {
		t.Fatalf("decoded Flight rows = %d, want %d", len(got), rows)
	}
	for index, value := range got {
		if value != int32(index) {
			t.Fatalf("decoded row %d = %d, want %d", index, value, index)
		}
	}
}

func TestFlightDictionaryFramesDoNotConsumeOffsets(t *testing.T) {
	schema, record := dictionaryBatch(t, memory.DefaultAllocator, 16, 4, 8)
	defer record.Release()
	protocol, err := New(schema, Options{})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	payload, err := protocol.EncodeRecordBatch(record)
	if err != nil {
		t.Fatalf("EncodeRecordBatch: %v", err)
	}
	frames, nextOffset, err := protocol.EncodeFlightData(payload, 5)
	if err != nil {
		t.Fatalf("EncodeFlightData: %v", err)
	}
	var dictionaries, records int
	for _, frame := range frames {
		if size := proto.Size(frame); size > TargetFlightDataBytes {
			t.Fatalf("frame size = %d, exceeds %d", size, TargetFlightDataBytes)
		}
		kind, err := flightMessageType(frame)
		if err != nil {
			t.Fatalf("flightMessageType: %v", err)
		}
		switch kind {
		case ipc.MessageDictionaryBatch:
			dictionaries++
			if len(frame.GetAppMetadata()) != 0 {
				t.Fatal("dictionary frame has app_metadata")
			}
		case ipc.MessageRecordBatch:
			metadata, err := ParseFlightBatchMetadata(frame.GetAppMetadata())
			if err != nil {
				t.Fatalf("record frame metadata: %v", err)
			}
			if metadata.OffsetID != 5 {
				t.Fatalf("record frame offset = %d, want 5", metadata.OffsetID)
			}
			records++
		default:
			t.Fatalf("unexpected Flight message type %v", kind)
		}
	}
	if dictionaries != 1 || records != 1 {
		t.Fatalf("frame counts: dictionaries=%d records=%d, want 1 each", dictionaries, records)
	}
	if nextOffset != 6 {
		t.Fatalf("next offset = %d, want 6", nextOffset)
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
	if _, err := protocol.planChunks(empty); err == nil ||
		err.Error() != "arrow protocol: Flight chunk input must contain at least one row" {
		t.Fatalf("empty batch chunk error = %v", err)
	}
}
