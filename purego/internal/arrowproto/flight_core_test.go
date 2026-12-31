//go:build zerobus_arrow

package arrowproto

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
)

type coreFlightEvent struct {
	frame *flight.FlightData
	err   error
}
type coreFlightCommand struct {
	ack    string
	err    error
	finish bool
}
type coreFlightConnection struct {
	schema   *flight.FlightData
	events   chan coreFlightEvent
	commands chan coreFlightCommand
}
type coreFlightServer struct {
	connections                   chan *coreFlightConnection
	holdEOF                       bool
	failFirstConnectionAfterFrame bool
}

func (s *coreFlightServer) doPut(rpc flight.FlightService_DoPutServer) error {
	schema, err := rpc.Recv()
	if err != nil {
		return err
	}
	c := &coreFlightConnection{schema: schema, events: make(chan coreFlightEvent, 8), commands: make(chan coreFlightCommand, 8)}
	select {
	case s.connections <- c:
	case <-rpc.Context().Done():
		return rpc.Context().Err()
	}
	if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
		return err
	}
	failFirstFrame := s.failFirstConnectionAfterFrame
	s.failFirstConnectionAfterFrame = false
	if failFirstFrame {
		frame, err := rpc.Recv()
		if err != nil {
			return err
		}
		c.events <- coreFlightEvent{frame: frame}
		select {
		case cmd := <-c.commands:
			if cmd.ack != "" {
				if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(cmd.ack)}); err != nil {
					return err
				}
			}
			return cmd.err
		case <-rpc.Context().Done():
			return rpc.Context().Err()
		}
	}
	reads := make(chan coreFlightEvent)
	go func() {
		var nextOffset int64
		for {
			frame, err := rpc.Recv()
			if err == nil {
				metadata, parseErr := ParseFlightBatchMetadata(frame.GetAppMetadata())
				if parseErr != nil || metadata.OffsetID != nextOffset {
					err = fmt.Errorf("frame offset = %d, want %d: %v", metadata.OffsetID, nextOffset, parseErr)
				} else {
					nextOffset++
				}
			}
			select {
			case reads <- coreFlightEvent{frame: frame, err: err}:
			case <-rpc.Context().Done():
				return
			}
			if err != nil {
				return
			}
		}
	}()
	for {
		select {
		case event := <-reads:
			c.events <- event
			if event.err != nil {
				if errors.Is(event.err, io.EOF) {
					if s.holdEOF {
						continue
					}
					return nil
				}
				return event.err
			}
		case cmd := <-c.commands:
			if cmd.err != nil {
				return cmd.err
			}
			if cmd.finish {
				return nil
			}
			if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(cmd.ack)}); err != nil {
				return err
			}
		case <-rpc.Context().Done():
			return rpc.Context().Err()
		}
	}
}

func coreFlightSetup(t *testing.T, cfg stream.Config, holdEOF bool, options ...Options) (context.Context, *FlightCore, *coreFlightServer) {
	t.Helper()
	return coreFlightSetupSchema(t, cfg, holdEOF, idSchema(nil), options...)
}

func coreFlightSetupSchema(t *testing.T, cfg stream.Config, holdEOF bool, schema *arrow.Schema, options ...Options) (context.Context, *FlightCore, *coreFlightServer) {
	return coreFlightSetupSchemaWithFailure(t, cfg, holdEOF, schema, false, options...)
}

func coreFlightSetupFailAfterFirstFrame(t *testing.T, cfg stream.Config) (context.Context, *FlightCore, *coreFlightServer) {
	return coreFlightSetupSchemaWithFailure(t, cfg, false, idSchema(nil), true)
}

func coreFlightSetupSchemaWithFailure(
	t *testing.T,
	cfg stream.Config,
	holdEOF bool,
	schema *arrow.Schema,
	failFirstConnectionAfterFrame bool,
	options ...Options,
) (context.Context, *FlightCore, *coreFlightServer) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &coreFlightServer{
		connections: make(chan *coreFlightConnection, 8), holdEOF: holdEOF,
		failFirstConnectionAfterFrame: failFirstConnectionAfterFrame,
	}
	flight.RegisterFlightServiceServer(server, &wireFlightServer{control: fake})
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(listener) }()
	t.Cleanup(func() { server.Stop(); <-done })
	conn, err := transport.Dial("passthrough:///bufnet", transport.WithGRPCDialOptions(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return listener.DialContext(ctx) })))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	var opts Options
	if len(options) > 0 {
		opts = options[0]
	}
	core, err := NewFlightCore(ctx, conn, stream.StreamParams{TableName: "c.s.t"}, cfg, schema, opts, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = core.Terminate() })
	if err := core.WaitReady(ctx); err != nil {
		t.Fatal(err)
	}
	return ctx, core, fake
}

func coreConnection(t *testing.T, ctx context.Context, s *coreFlightServer) *coreFlightConnection {
	t.Helper()
	select {
	case c := <-s.connections:
		return c
	case <-ctx.Done():
		t.Fatal("timed out waiting for connection")
		return nil
	}
}
func coreEvent(t *testing.T, ctx context.Context, c *coreFlightConnection) coreFlightEvent {
	t.Helper()
	select {
	case e := <-c.events:
		return e
	case <-ctx.Done():
		t.Fatal("timed out waiting for frame or half-close")
		return coreFlightEvent{}
	}
}
func coreRows(t *testing.T, c *coreFlightConnection, frame *flight.FlightData) []int32 {
	t.Helper()
	reader, err := flight.NewRecordReader(&flightFrameReader{frames: []*flight.FlightData{c.schema, frame}})
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Release()
	var rows []int32
	for reader.Next() {
		col := reader.RecordBatch().Column(0).(*array.Int32)
		for i := 0; i < col.Len(); i++ {
			rows = append(rows, col.Value(i))
		}
	}
	if err := reader.Err(); err != nil {
		t.Fatal(err)
	}
	return rows
}
func coreBatch(t *testing.T, s *FlightCore, ctx context.Context, rows ...int32) int64 {
	t.Helper()
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), rows)
	defer batch.Release()
	offset, err := s.IngestRecordBatch(ctx, batch)
	if err != nil {
		t.Fatal(err)
	}
	return offset
}
func coreAck(c *coreFlightConnection, offset int, rows int) {
	c.commands <- coreFlightCommand{ack: fmt.Sprintf(`{"ack_up_to_offset":%d,"ack_up_to_records":%d}`, offset, rows)}
}
func coreConfig() stream.Config {
	cfg := stream.DefaultConfig()
	cfg.RecoveryBackoff = time.Millisecond
	cfg.DrainTimeout = 3 * time.Second
	return cfg
}

func TestFlightCoreOneChunkSendsCanonicalMessage(t *testing.T) {
	for _, tc := range []struct {
		name        string
		compression Compression
	}{
		{name: "none", compression: CompressionNone},
		{name: "lz4", compression: CompressionLZ4},
		{name: "zstd", compression: CompressionZstd},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, s, fake := coreFlightSetup(t, coreConfig(), false, Options{Compression: tc.compression})
			c := coreConnection(t, ctx, fake)
			rows := []int32{3, 5, 8, 13}
			batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), rows)
			defer batch.Release()

			payload, err := s.protocol.EncodeRecordBatch(batch)
			if err != nil || len(payload.chunkRows) != 1 {
				t.Fatalf("EncodeRecordBatch chunks=%v, error=%v", payload.chunkRows, err)
			}
			canonical := &flightDataCollector{}
			options, err := s.protocol.flightWriterOptions()
			if err != nil {
				t.Fatal(err)
			}
			writer := flight.NewRecordWriter(canonical, options...)
			if err := writer.Write(batch); err != nil {
				t.Fatal(err)
			}
			if err := writer.Close(); err != nil {
				t.Fatal(err)
			}
			if len(canonical.frames) != 2 {
				t.Fatalf("canonical frames = %d, want schema and one batch", len(canonical.frames))
			}

			if _, err := s.IngestRecordBatch(ctx, batch); err != nil {
				t.Fatal(err)
			}
			event := coreEvent(t, ctx, c)
			if event.err != nil {
				t.Fatal(event.err)
			}
			want := canonical.frames[1]
			if !bytes.Equal(event.frame.DataHeader, want.DataHeader) ||
				!bytes.Equal(event.frame.DataBody, want.DataBody) {
				t.Fatal("sent frame differs from canonical Flight IPC message")
			}
			if got := coreRows(t, c, event.frame); !reflect.DeepEqual(got, rows) {
				t.Fatalf("server decoded rows = %v, want %v", got, rows)
			}
			metadata, err := ParseFlightBatchMetadata(event.frame.AppMetadata)
			if err != nil || metadata.OffsetID != 0 {
				t.Fatalf("frame metadata = %+v, error = %v", metadata, err)
			}
			coreAck(c, 0, len(rows))
			if err := s.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFlightCoreCumulativeAckFlushAndCloseDrain(t *testing.T) {
	ctx, s, fake := coreFlightSetup(t, coreConfig(), true)
	c := coreConnection(t, ctx, fake)
	first := coreBatch(t, s, ctx, 1, 2)
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{3, 4, 5})
	payload, err := s.protocol.EncodeRecordBatch(batch)
	batch.Release()
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.IngestIPC(ctx, payload.IPCBytes())
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range [][]int32{{1, 2}, {3, 4, 5}} {
		event := coreEvent(t, ctx, c)
		if event.err != nil || !reflect.DeepEqual(coreRows(t, c, event.frame), want) {
			t.Fatalf("frame = %+v, want %v", event, want)
		}
	}
	coreAck(c, 0, 2)
	if err := s.WaitForOffset(ctx, first); err != nil {
		t.Fatal(err)
	}
	flushCtx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	err = s.Flush(flushCtx)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush before second ack = %v, want deadline exceeded", err)
	}
	coreAck(c, 1, 5)
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if err := s.WaitForOffset(ctx, second); err != nil {
		t.Fatal(err)
	}
	closed := make(chan error, 1)
	go func() { closed <- s.Close() }()
	if event := coreEvent(t, ctx, c); !errors.Is(event.err, io.EOF) {
		t.Fatalf("half-close = %v, want EOF", event.err)
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned before EOF: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	c.commands <- coreFlightCommand{finish: true}
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Close did not drain")
	}
}

func TestFlightCoreRotationReplaysOnlyUnackedSuffix(t *testing.T) {
	for _, inlineAck := range []bool{false, true} {
		t.Run(fmt.Sprintf("inline ack=%t", inlineAck), func(t *testing.T) {
			ctx, s, fake := coreFlightSetup(t, coreConfig(), false)
			first := coreConnection(t, ctx, fake)
			completed := coreBatch(t, s, ctx, 0, 1)
			offset := coreBatch(t, s, ctx, 2, 3, 4, 5)
			for _, want := range [][]int32{{0, 1}, {2, 3, 4, 5}} {
				if got := coreRows(t, first, coreEvent(t, ctx, first).frame); !reflect.DeepEqual(got, want) {
					t.Fatalf("initial rows = %v, want %v", got, want)
				}
			}
			acked := 4
			if inlineAck {
				acked = 2
			}
			coreAck(first, 1, acked)
			if err := s.WaitForOffset(ctx, completed); err != nil {
				t.Fatal(err)
			}
			rotationRows := 0
			if inlineAck {
				rotationRows = 4
			}
			first.commands <- coreFlightCommand{ack: fmt.Sprintf(`{"ack_up_to_offset":-1,"ack_up_to_records":%d,"close_stream_duration_ms":0}`, rotationRows)}
			second := coreConnection(t, ctx, fake)
			if got := coreRows(t, second, coreEvent(t, ctx, second).frame); !reflect.DeepEqual(got, []int32{4, 5}) {
				t.Fatalf("replayed rows = %v, want [4 5]", got)
			}
			coreAck(second, 0, 2)
			if err := s.Flush(ctx); err != nil {
				t.Fatal(err)
			}
			if err := s.WaitForOffset(ctx, offset); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFlightCoreFailureRecoveryAndTerminalStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    codes.Code
		recover bool
	}{
		{"unavailable", codes.Unavailable, true}, {"permission denied", codes.PermissionDenied, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, s, fake := coreFlightSetup(t, coreConfig(), false)
			first := coreConnection(t, ctx, fake)
			coreBatch(t, s, ctx, 9)
			if got := coreRows(t, first, coreEvent(t, ctx, first).frame); !reflect.DeepEqual(got, []int32{9}) {
				t.Fatalf("initial rows = %v", got)
			}
			first.commands <- coreFlightCommand{err: status.Error(tc.code, "test failure")}
			if tc.recover {
				second := coreConnection(t, ctx, fake)
				if got := coreRows(t, second, coreEvent(t, ctx, second).frame); !reflect.DeepEqual(got, []int32{9}) {
					t.Fatalf("replay = %v", got)
				}
				coreAck(second, 0, 1)
				if err := s.Flush(ctx); err != nil {
					t.Fatal(err)
				}
			} else {
				err := s.Flush(ctx)
				want := "stream: recv: transport: recv on stream flight-stream: rpc error: code = PermissionDenied desc = test failure"
				if err == nil || err.Error() != want || stream.IsRetryable(err) {
					t.Fatalf("Flush = %v, want %q non-retryable", err, want)
				}
				_ = s.Terminate()
				unacked, err := s.GetUnackedBatches()
				if err != nil || len(unacked) != 1 {
					t.Fatalf("unacked = %d, error = %v", len(unacked), err)
				}
				batch, err := s.protocol.decodeIPC(unacked[0])
				if err != nil {
					t.Fatal(err)
				}
				defer batch.Release()
				if got := batch.Column(0).(*array.Int32).Value(0); got != 9 {
					t.Fatalf("unacked row = %d", got)
				}
			}
		})
	}
}

// TestFlightCoreSparseUnionSnapshotCanBeReingested sends a sparse union in
// several Flight chunks, acknowledges the first one and fails the stream. The
// snapshot is the Slice suffix; it must re-ingest and replay those rows.
func TestFlightCoreSparseUnionSnapshotCanBeReingested(t *testing.T) {
	const rows = 600
	builder := array.NewInt32Builder(memory.DefaultAllocator)
	for row := range rows {
		builder.Append(int32(row * 10))
	}
	child := builder.NewArray()
	builder.Release()
	defer child.Release()
	unionType := arrow.SparseUnionOf(
		[]arrow.Field{{Name: "value", Type: arrow.PrimitiveTypes.Int32}},
		[]arrow.UnionTypeCode{0},
	)
	// Spare capacity keeps this test off the arrow-go type-codes overread
	// that the separate sparse-union padding fix covers.
	typeIDs := memory.NewBufferBytes(make([]byte, rows, rows+64))
	defer typeIDs.Release()
	column := array.NewSparseUnion(unionType, rows, []arrow.Array{child}, typeIDs, 0)
	defer column.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "union", Type: unionType}}, nil)
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	defer batch.Release()

	ctx, first, fake := coreFlightSetupSchema(t, coreConfig(), false, schema)
	first.protocol.flightTarget = 1024
	connection := coreConnection(t, ctx, fake)
	if _, err := first.IngestRecordBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	initial := coreEvent(t, ctx, connection)
	if initial.err != nil {
		t.Fatal(initial.err)
	}
	firstReader := readFlightFrames(t, first.protocol, []*flight.FlightData{initial.frame})
	if !firstReader.Next() {
		t.Fatalf("read first frame: %v", firstReader.Err())
	}
	acked := firstReader.RecordBatch().NumRows()
	firstReader.Release()
	if acked == 0 || acked >= rows {
		t.Fatalf("first frame rows = %d, want a prefix shorter than %d", acked, rows)
	}
	// The fake drops the ack of a command that also carries an error, so the
	// ack goes first. The stream reads it before the status.
	coreAck(connection, 0, int(acked))
	connection.commands <- coreFlightCommand{err: status.Error(codes.PermissionDenied, "stop after first frame")}
	if err := first.Flush(ctx); err == nil {
		t.Fatal("Flush succeeded after a terminal failure")
	}
	_ = first.Terminate()
	snapshot, err := first.GetUnackedBatches()
	if err != nil || len(snapshot) != 1 {
		t.Fatalf("snapshot count = %d, error = %v", len(snapshot), err)
	}
	again, err := first.GetUnackedBatches()
	if err != nil || len(again) != 1 {
		t.Fatalf("second snapshot count = %d, error = %v", len(again), err)
	}
	snapshot[0][0] ^= 0xff
	if bytes.Equal(snapshot[0], again[0]) {
		t.Fatal("snapshots share their bytes")
	}

	want := array.NewSlice(column, acked, rows)
	defer want.Release()
	replayCtx, replay, replayFake := coreFlightSetupSchema(t, coreConfig(), false, schema)
	replay.protocol.flightTarget = 1024
	replayConnection := coreConnection(t, replayCtx, replayFake)
	if _, err := replay.IngestIPC(replayCtx, again[0]); err != nil {
		t.Fatal(err)
	}
	var replayed int64
	for offset := 0; replayed < int64(want.Len()); offset++ {
		event := coreEvent(t, replayCtx, replayConnection)
		if event.err != nil {
			t.Fatal(event.err)
		}
		reader := readFlightFrames(t, replay.protocol, []*flight.FlightData{event.frame})
		if !reader.Next() {
			t.Fatalf("read replayed frame %d: %v", offset, reader.Err())
		}
		got := reader.RecordBatch().Column(0)
		end := replayed + int64(got.Len())
		if end > int64(want.Len()) {
			t.Fatalf("replayed %d rows, want %d", end, want.Len())
		}
		part := array.NewSlice(want, replayed, end)
		equal := array.Equal(part, got)
		part.Release()
		reader.Release()
		if !equal {
			t.Fatalf("replayed rows %d:%d differ from the unacknowledged suffix", replayed, end)
		}
		replayed = end
		coreAck(replayConnection, offset, int(replayed))
	}
	if err := replay.Flush(replayCtx); err != nil {
		t.Fatal(err)
	}
}

func TestFlightCoreReplaysUnackedRowsAfterMidPayloadFailure(t *testing.T) {
	cfg := coreConfig()
	cfg.MaxPayloadBytes = 1 << 20
	ctx, s, fake := coreFlightSetupFailAfterFirstFrame(t, cfg)
	first := coreConnection(t, ctx, fake)

	const rowCount = 400_000
	rows := make([]int32, rowCount)
	for i := range rows {
		rows[i] = int32(i)
	}
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), rows)
	defer batch.Release()
	payload, err := s.protocol.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload.chunkRows) < 2 {
		t.Fatalf("planned chunks = %d, want multiple frames", len(payload.chunkRows))
	}
	if _, err := s.IngestRecordBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}

	initial := coreEvent(t, ctx, first)
	if initial.err != nil {
		t.Fatal(initial.err)
	}
	firstRows := coreRows(t, first, initial.frame)
	if len(firstRows) == 0 || len(firstRows) >= len(rows) ||
		!reflect.DeepEqual(firstRows, rows[:len(firstRows)]) {
		t.Fatalf("first frame rows = %d, want a non-empty prefix shorter than the batch", len(firstRows))
	}
	metadata, err := ParseFlightBatchMetadata(initial.frame.AppMetadata)
	if err != nil || metadata.OffsetID != 0 {
		t.Fatalf("first frame metadata = %+v, error = %v", metadata, err)
	}
	first.commands <- coreFlightCommand{
		ack: fmt.Sprintf(`{"ack_up_to_offset":0,"ack_up_to_records":%d}`, len(firstRows)),
		err: status.Error(codes.Unavailable, "failure after first frame"),
	}

	second := coreConnection(t, ctx, fake)
	replayed, replayOffset := 0, int64(0)
	for replayed < len(rows)-len(firstRows) {
		event := coreEvent(t, ctx, second)
		if event.err != nil {
			t.Fatal(event.err)
		}
		metadata, err := ParseFlightBatchMetadata(event.frame.AppMetadata)
		if err != nil || metadata.OffsetID != replayOffset {
			t.Fatalf("replay frame metadata = %+v, error = %v, want offset %d", metadata, err, replayOffset)
		}
		got := coreRows(t, second, event.frame)
		if len(got) == 0 || replayed+len(got) > len(rows)-len(firstRows) {
			t.Fatalf("replayed frame has %d rows at position %d", len(got), replayed)
		}
		for index, row := range got {
			if want := rows[len(firstRows)+replayed+index]; row != want {
				t.Fatalf("replayed row %d = %d, want %d", len(firstRows)+replayed+index, row, want)
			}
		}
		replayed += len(got)
		coreAck(second, int(replayOffset), replayed)
		replayOffset++
	}
	if replayed != len(rows)-len(firstRows) {
		t.Fatalf("replayed rows = %d, want %d", replayed, len(rows)-len(firstRows))
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFlightCoreBufferLimitReachesEncoderAndAdmission(t *testing.T) {
	cfg := coreConfig()
	cfg.MaxBufferedPayloadBytes = 1024
	ctx, s, _ := coreFlightSetup(t, cfg, false, Options{MaxBufferedPayloadBytes: 8})
	if s.protocol.maxBodyBytes != 1024 {
		t.Fatalf("encoder limit = %d", s.protocol.maxBodyBytes)
	}
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{1})
	defer batch.Release()
	_, err := s.IngestRecordBatch(ctx, batch)
	if !errors.Is(err, stream.ErrPayloadTooLarge) || !strings.Contains(err.Error(), "limit 1024") {
		t.Fatalf("IngestRecordBatch = %v, want payload limit 1024", err)
	}
	p, err := New(idSchema(nil), Options{})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := p.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	data := payload.IPCBytes()
	_, err = s.IngestIPC(ctx, data)
	if !errors.Is(err, stream.ErrPayloadTooLarge) || !strings.Contains(err.Error(), "limit 1024") {
		t.Fatalf("IngestIPC = %v, want payload limit 1024", err)
	}
	largeBatch := idBatch(t, memory.DefaultAllocator, idSchema(nil), make([]int32, 512))
	defer largeBatch.Release()
	largePayload, err := p.EncodeRecordBatch(largeBatch)
	if err != nil {
		t.Fatal(err)
	}
	_, err = s.protocol.EncodeIPC(largePayload.IPCBytes())
	if err == nil || !strings.Contains(err.Error(), "exceeds limit 1024") || stream.IsRetryable(err) {
		t.Fatalf("encoder = %v, want non-retryable body limit 1024", err)
	}
}

func TestFlightCoreCustomMetadataWithinPayloadLimit(t *testing.T) {
	for _, ingestIPC := range []bool{false, true} {
		name := "record batch"
		if ingestIPC {
			name = "IPC"
		}
		t.Run(name, func(t *testing.T) {
			cfg := coreConfig()
			cfg.MaxPayloadBytes = 1 << 20
			ctx, s, fake := coreFlightSetup(t, cfg, false)
			c := coreConnection(t, ctx, fake)
			base := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{42})
			defer base.Release()
			metadata := arrow.NewMetadata([]string{"large"}, []string{strings.Repeat("x", 3<<19)})
			batch := array.NewRecordBatchWithMetadata(base.Schema(), base.Columns(), 1, metadata)
			defer batch.Release()
			if ingestIPC {
				data, err := s.protocol.serialize(batch)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := s.IngestIPC(ctx, data); err != nil {
					t.Fatalf("IngestIPC: %v", err)
				}
			} else if _, err := s.IngestRecordBatch(ctx, batch); err != nil {
				t.Fatalf("IngestRecordBatch: %v", err)
			}
			event := coreEvent(t, ctx, c)
			if event.err != nil {
				t.Fatal(event.err)
			}
			if size := proto.Size(event.frame); size > cfg.MaxPayloadBytes {
				t.Fatalf("frame size = %d, limit = %d", size, cfg.MaxPayloadBytes)
			}
			header, err := ipcRootTable(event.frame.DataHeader)
			if err != nil {
				t.Fatal(err)
			}
			if _, has, err := ipcTableField(header, messageCustomMetadataSlot, 4); err != nil || has {
				t.Fatalf("record batch header has custom metadata = %v, err = %v", has, err)
			}
			if got := coreRows(t, c, event.frame); !reflect.DeepEqual(got, []int32{42}) {
				t.Fatalf("frame rows = %v", got)
			}
			coreAck(c, 0, 1)
			if err := s.Flush(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestFlightCoreChunksWithinPayloadLimit(t *testing.T) {
	cfg := coreConfig()
	cfg.MaxPayloadBytes = 1 << 20
	ctx, s, fake := coreFlightSetup(t, cfg, false)
	c := coreConnection(t, ctx, fake)
	rows := make([]int32, 400_000)
	for i := range rows {
		rows[i] = int32(i)
	}
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), rows)
	defer batch.Release()
	if _, err := s.IngestRecordBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	payload, err := s.protocol.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	suffix, err := s.protocol.Slice(payload, 10)
	if err != nil || suffix.maxWireBytes > cfg.MaxPayloadBytes {
		t.Fatalf("sliced payload = %v, err = %v", suffix, err)
	}
	count, frames := 0, 0
	for count < len(rows) {
		event := coreEvent(t, ctx, c)
		if event.err != nil || proto.Size(event.frame) > cfg.MaxPayloadBytes {
			t.Fatalf("frame size/err = %d/%v", proto.Size(event.frame), event.err)
		}
		got := coreRows(t, c, event.frame)
		if !reflect.DeepEqual(got, rows[count:count+len(got)]) {
			t.Fatal("frame rows differ")
		}
		count += len(got)
		coreAck(c, frames, count)
		frames++
	}
	if frames < 2 {
		t.Fatalf("got %d frame(s), want multiple", frames)
	}
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestFlightCoreRejectsUnusablePayloadLimit(t *testing.T) {
	cfg := coreConfig()
	cfg.MaxPayloadBytes = 128
	_, err := NewFlightCore(context.Background(), &transport.Conn{}, stream.StreamParams{}, cfg, idSchema(nil), Options{}, nil)
	if err == nil || !errors.Is(err, transport.ErrInvalidParams) ||
		!strings.Contains(err.Error(), "MaxPayloadBytes must be at least 129") {
		t.Fatalf("NewFlightCore = %v, want minimum limit error wrapping invalid parameters", err)
	}
}

func TestFlightCoreRejectsOversizeFrameBeforeEnqueue(t *testing.T) {
	cfg := coreConfig()
	cfg.MaxPayloadBytes = 129
	ctx, s, _ := coreFlightSetup(t, cfg, false)
	batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{1})
	defer batch.Release()
	_, err := s.IngestRecordBatch(ctx, batch)
	if !errors.Is(err, stream.ErrPayloadTooLarge) || !strings.Contains(err.Error(), "MaxPayloadBytes=129") {
		t.Fatalf("ingest = %v, want MaxPayloadBytes=129", err)
	}
}

func TestFlightPayloadBoundsIncludeReplayAndWire(t *testing.T) {
	for _, compression := range []Compression{CompressionNone, CompressionLZ4, CompressionZstd} {
		t.Run(fmt.Sprint(compression), func(t *testing.T) {
			p, err := New(idSchema(nil), Options{Compression: compression})
			if err != nil {
				t.Fatal(err)
			}
			batch := idBatch(t, memory.DefaultAllocator, idSchema(nil), []int32{1, 2, 3, 4})
			defer batch.Release()
			estimate, err := p.EstimateRecordBatchRetainedSize(batch)
			if err != nil {
				t.Fatal(err)
			}
			payload, err := p.EncodeRecordBatch(batch)
			if err != nil {
				t.Fatal(err)
			}
			suffix, err := p.Slice(payload, 2)
			if err != nil {
				t.Fatal(err)
			}
			if cap(suffix.ipcBytes) != len(suffix.ipcBytes) {
				t.Fatalf("slice IPC len=%d cap=%d, want exact capacity", len(suffix.ipcBytes), cap(suffix.ipcBytes))
			}
			weight := payload.retainedSizeWithReplayBound()
			if weight >= estimate {
				t.Fatalf("reconciled weight = %d, estimate = %d", weight, estimate)
			}
			for _, item := range []*Payload{payload, suffix} {
				if item.RetainedSize() > weight {
					t.Fatalf("retained = %d, reconciled weight = %d", item.RetainedSize(), weight)
				}
				frames, _, err := p.EncodeFlightData(item, 9223372036854775807)
				if err != nil {
					t.Fatal(err)
				}
				for _, frame := range frames {
					if size := proto.Size(frame); size > item.maxWireBytes {
						t.Fatalf("wire size = %d, bound = %d", size, item.maxWireBytes)
					}
				}
			}
		})
	}
}

func TestFlightReplayReservationCoversSlices(t *testing.T) {
	for _, shape := range []string{"nullable int64", "nullable string", "list<int32>"} {
		for _, compression := range []Compression{CompressionNone, CompressionLZ4, CompressionZstd} {
			t.Run(fmt.Sprintf("%s/%d", shape, compression), func(t *testing.T) {
				const rows = 1024
				allocator := memory.DefaultAllocator
				var column arrow.Array
				var dataType arrow.DataType
				switch shape {
				case "nullable int64":
					builder := array.NewInt64Builder(allocator)
					for row := range rows {
						if row%4 == 0 {
							builder.AppendNull()
						} else if row < rows/2 {
							builder.Append(1)
						} else {
							builder.Append(int64(uint64(row) * 0x9e3779b97f4a7c15))
						}
					}
					column = builder.NewArray()
					builder.Release()
					dataType = arrow.PrimitiveTypes.Int64
				case "nullable string":
					builder := array.NewStringBuilder(allocator)
					for row := range rows {
						if row%4 == 0 {
							builder.AppendNull()
						} else if row < rows/2 {
							builder.AppendString("repeated-value")
						} else {
							builder.AppendString(fmt.Sprintf("%016x", uint64(row)*0x9e3779b97f4a7c15))
						}
					}
					column = builder.NewArray()
					builder.Release()
					dataType = arrow.BinaryTypes.String
				case "list<int32>":
					builder := array.NewListBuilder(allocator, arrow.PrimitiveTypes.Int32)
					for row := range rows {
						if row%4 == 0 {
							builder.AppendNull()
							continue
						}
						builder.Append(true)
						values := builder.ValueBuilder().(*array.Int32Builder)
						if row < rows/2 {
							values.Append(1)
							values.Append(1)
						} else {
							values.Append(int32(uint64(row) * 0x9e3779b97f4a7c15))
							values.Append(int32(uint64(row+1) * 0x9e3779b97f4a7c15))
						}
					}
					column = builder.NewArray()
					builder.Release()
					dataType = arrow.ListOf(arrow.PrimitiveTypes.Int32)
				}
				defer column.Release()
				schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dataType, Nullable: true}}, nil)
				batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
				defer batch.Release()
				protocol, err := New(schema, Options{Compression: compression})
				if err != nil {
					t.Fatal(err)
				}
				estimate, err := protocol.EstimateRecordBatchRetainedSize(batch)
				if err != nil {
					t.Fatal(err)
				}
				payload, err := protocol.EncodeRecordBatch(batch)
				if err != nil {
					t.Fatal(err)
				}
				weight := payload.retainedSizeWithReplayBound()
				if weight >= estimate {
					t.Fatalf("reconciled weight = %d, estimate = %d", weight, estimate)
				}
				for _, prefix := range []uint64{1, rows / 2, rows - 1} {
					suffix, err := protocol.Slice(payload, prefix)
					if err != nil {
						t.Fatalf("Slice(%d): %v", prefix, err)
					}
					if got := suffix.RetainedSize(); got > weight {
						t.Fatalf("Slice(%d) retained = %d, reconciled weight = %d", prefix, got, weight)
					}
				}
			})
		}
	}
}

func TestFlightCoreReconcilesDictionaryReservation(t *testing.T) {
	const rows, distinct = 1_000_000, 100
	allocator := memory.NewCheckedAllocator(memory.DefaultAllocator)
	defer allocator.AssertSize(t, 0)
	valuesBuilder := array.NewInt64Builder(allocator)
	for value := range distinct {
		valuesBuilder.Append(int64(value))
	}
	values := valuesBuilder.NewArray()
	valuesBuilder.Release()
	defer values.Release()
	indicesBuilder := array.NewInt32Builder(allocator)
	for row := range rows {
		indicesBuilder.Append(int32(row % distinct))
	}
	indices := indicesBuilder.NewArray()
	indicesBuilder.Release()
	defer indices.Release()
	dictionaryType := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.PrimitiveTypes.Int64}
	column := array.NewDictionaryArray(dictionaryType, indices, values)
	defer column.Release()
	schema := arrow.NewSchema([]arrow.Field{{Name: "value", Type: dictionaryType}}, nil)
	batch := array.NewRecordBatch(schema, []arrow.Array{column}, rows)
	defer batch.Release()
	protocol, err := New(schema, Options{Allocator: allocator})
	if err != nil {
		t.Fatal(err)
	}
	estimate, err := protocol.EstimateRecordBatchRetainedSize(batch)
	if err != nil {
		t.Fatal(err)
	}
	payload, err := protocol.EncodeRecordBatch(batch)
	if err != nil {
		t.Fatal(err)
	}
	want := payload.retainedSizeWithReplayBound()
	if want >= estimate {
		t.Fatalf("reconciled weight = %d, estimate = %d", want, estimate)
	}
	cfg := coreConfig()
	cfg.MaxBufferedPayloadBytes = estimate + want
	ctx, stream, _ := coreFlightSetupSchema(t, cfg, false, schema, Options{Allocator: allocator})
	if _, err := stream.IngestRecordBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	admissionCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	if _, err := stream.IngestRecordBatch(admissionCtx, batch); err != nil {
		t.Fatalf("second admission after reconciliation: %v", err)
	}
	if err := stream.Terminate(); err != nil {
		t.Fatal(err)
	}
}

func TestFlightCoreReingestsUnackedDictionaryIPC(t *testing.T) {
	schema, batch := dictionaryBatch(t, memory.DefaultAllocator, 4, 2, 8)
	defer batch.Release()
	ctx, first, server := coreFlightSetupSchema(t, coreConfig(), false, schema)
	connection := coreConnection(t, ctx, server)
	if _, err := first.IngestRecordBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if event := coreEvent(t, ctx, connection); event.err != nil {
		t.Fatal(event.err)
	}
	if err := first.Terminate(); err != nil {
		t.Fatal(err)
	}
	unacked, err := first.GetUnackedBatches()
	if err != nil || len(unacked) != 1 {
		t.Fatalf("unacked = %d, error = %v", len(unacked), err)
	}
	ctx2, second, server2 := coreFlightSetupSchema(t, coreConfig(), false, schema)
	connection2 := coreConnection(t, ctx2, server2)
	if _, err := second.IngestIPC(ctx2, unacked[0]); err != nil {
		t.Fatal(err)
	}
	if event := coreEvent(t, ctx2, connection2); event.err != nil {
		t.Fatal(event.err)
	}
	coreAck(connection2, 0, 4)
	if err := second.Flush(ctx2); err != nil {
		t.Fatal(err)
	}
}

func TestFlightCoreIgnoresNoProgressResponse(t *testing.T) {
	ctx, s, fake := coreFlightSetup(t, coreConfig(), false)
	c := coreConnection(t, ctx, fake)
	coreBatch(t, s, ctx, 1, 2)
	if event := coreEvent(t, ctx, c); event.err != nil {
		t.Fatal(event.err)
	}
	c.commands <- coreFlightCommand{ack: `{"ack_up_to_offset":-1,"ack_up_to_records":0}`}
	coreAck(c, 0, 2)
	if err := s.Flush(ctx); err != nil {
		t.Fatal(err)
	}
}
