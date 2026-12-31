//go:build zerobus_arrow

package zerobus

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	flightpb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/internal/arrowproto"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
)

type arrowFrames struct{ frames []*flight.FlightData }

func (r *arrowFrames) Recv() (*flight.FlightData, error) {
	if len(r.frames) == 0 {
		return nil, io.EOF
	}
	f := r.frames[0]
	r.frames = r.frames[1:]
	return f, nil
}

type publicFlightServer struct {
	flightpb.UnimplementedFlightServiceServer
	ack        bool
	ackOnEOF   bool
	partial    bool
	rejectOpen bool
	blockOpen  bool
	// failAfterBatch ends the stream with PermissionDenied after the first
	// batch, and after its ack when ack is set.
	failAfterBatch bool
	received       chan int64
	headers        chan string
}

type publicDialObservation struct {
	dials  atomic.Int32
	closes atomic.Int32
}

type observedArrowConn struct {
	net.Conn
	observation *publicDialObservation
	once        sync.Once
	err         error
}

func (c *observedArrowConn) Close() error {
	c.once.Do(func() {
		c.observation.closes.Add(1)
		c.err = c.Conn.Close()
	})
	return c.err
}

func (s *publicFlightServer) DoPut(rpc flight.FlightService_DoPutServer) error {
	md, _ := metadata.FromIncomingContext(rpc.Context())
	s.headers <- strings.Join(md.Get("authorization"), ",")
	schema, err := rpc.Recv()
	if err != nil {
		return err
	}
	if s.rejectOpen {
		return status.Error(codes.PermissionDenied, "test open rejection")
	}
	if s.blockOpen {
		<-rpc.Context().Done()
		return rpc.Context().Err()
	}
	if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
		return err
	}
	var rows, offset int64
	for {
		frame, err := rpc.Recv()
		if err == io.EOF {
			if s.ackOnEOF && offset > 0 {
				return rpc.Send(&flight.PutResult{AppMetadata: []byte(fmt.Sprintf(`{"ack_up_to_offset":%d,"ack_up_to_records":%d}`, offset-1, rows))})
			}
			return nil
		}
		if err != nil {
			return err
		}
		r, err := flight.NewRecordReader(&arrowFrames{frames: []*flight.FlightData{schema, frame}})
		if err != nil {
			return err
		}
		if !r.Next() {
			err = r.Err()
			r.Release()
			return fmt.Errorf("missing batch: %v", err)
		}
		count := r.RecordBatch().NumRows()
		r.Release()
		rows += count
		s.received <- count
		if s.partial {
			if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":1}`)}); err != nil {
				return err
			}
			return status.Error(codes.PermissionDenied, "test rejection")
		}
		if s.ack {
			if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(fmt.Sprintf(`{"ack_up_to_offset":%d,"ack_up_to_records":%d}`, offset, rows))}); err != nil {
				return err
			}
		}
		if s.failAfterBatch {
			return status.Error(codes.PermissionDenied, "stream failed by test server")
		}
		offset++
	}
}

func publicArrowSetup(t *testing.T, ack bool, observe ...*publicDialObservation) (*SDK, *publicFlightServer, *arrow.Schema) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &publicFlightServer{ack: ack, received: make(chan int64, 16), headers: make(chan string, 16)}
	flight.RegisterFlightServiceServer(server, fake)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(lis) }()
	t.Cleanup(func() { server.Stop(); <-done })
	dial := func() (*transport.Conn, error) {
		var observation *publicDialObservation
		if len(observe) > 0 {
			observation = observe[0]
		}
		options := []transport.DialOption{transport.WithGRPCDialOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				conn, err := lis.DialContext(ctx)
				if err != nil || observation == nil {
					return conn, err
				}
				return &observedArrowConn{Conn: conn, observation: observation}, nil
			}),
		)}
		conn, err := transport.Dial("passthrough:///bufnet", options...)
		if err == nil && observation != nil {
			observation.dials.Add(1)
		}
		return conn, err
	}
	sdk := newSDK(nil, "https://example.test", "https://workspace.test", defaultSDKConfig())
	sdk.dialConn = dial
	t.Cleanup(func() { _ = sdk.Close() })
	return sdk, fake, arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
}

func publicArrowBatch(t *testing.T, schema *arrow.Schema) arrow.RecordBatch {
	t.Helper()
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues([]int64{1, 2}, nil)
	col := b.NewArray()
	defer col.Release()
	return array.NewRecordBatch(schema, []arrow.Array{col}, 2)
}

func publicArrowIPC(t *testing.T, batch arrow.RecordBatch) []byte {
	t.Helper()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(batch.Schema()))
	if err := w.Write(batch); err != nil {
		t.Fatal(err)
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func publicArrowCreate(t *testing.T, sdk *SDK, schema *arrow.Schema) *ArrowStream {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, WithWaitForReady())
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func assertArrowConnClosedOnce(t *testing.T, observation *publicDialObservation) {
	t.Helper()
	if got := observation.dials.Load(); got != 1 {
		t.Fatalf("dedicated connection dials = %d, want 1", got)
	}
	if got := observation.closes.Load(); got != 1 {
		t.Fatalf("connections closed = %d, want 1", got)
	}
}

func TestArrowStreamDedicatedConnectionRelease(t *testing.T) {
	tests := []struct {
		name       string
		failCreate bool
		action     func(*SDK, *ArrowStream) error
	}{
		{"Close", false, func(_ *SDK, st *ArrowStream) error { return st.Close() }},
		{"Abort", false, func(_ *SDK, st *ArrowStream) error { return st.Abort() }},
		{"SDK.Close", false, func(sdk *SDK, _ *ArrowStream) error { return sdk.Close() }},
		{"WaitForReady failure", true, nil},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			observation := &publicDialObservation{}
			sdk, fake, schema := publicArrowSetup(t, true, observation)
			provider := NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
			if tc.failCreate {
				fake.rejectOpen = true
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", provider, schema, WithWaitForReady())
				if err == nil || Retryable(err) {
					t.Fatalf("failed WaitForReady create = %v", err)
				}
				sdk.mu.Lock()
				remaining := len(sdk.streams)
				sdk.mu.Unlock()
				if remaining != 0 {
					t.Fatalf("SDK stream registry has %d entries after failed create", remaining)
				}
			} else {
				st := publicArrowCreate(t, sdk, schema)
				if err := tc.action(sdk, st); err != nil {
					t.Fatal(err)
				}
			}
			if err := sdk.Close(); err != nil {
				t.Fatal(err)
			}
			assertArrowConnClosedOnce(t, observation)
		})
	}
}

func TestArrowStreamIngestFlushClose(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, true)
	st := publicArrowCreate(t, sdk, schema)
	if st.ID() == "" {
		t.Fatal("empty stream ID")
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		var offset int64
		var err error
		if i == 0 {
			offset, err = st.IngestBatchOffset(batch)
		} else {
			offset, err = st.IngestIPCOffset(publicArrowIPC(t, batch))
		}
		if err != nil || offset != int64(i) {
			t.Fatalf("offset %d: %d %v", i, offset, err)
		}
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.WaitForOffset(1); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		select {
		case n := <-fake.received:
			if n != 2 {
				t.Fatalf("rows = %d", n)
			}
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Arrow batch")
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	if !st.IsClosed() {
		t.Fatal("not closed")
	}
	if _, err := st.IngestBatchOffset(batch); err == nil || Retryable(err) {
		t.Fatalf("closed ingest: %v", err)
	}
	if unacked, err := st.GetUnackedBatches(); err != nil || len(unacked) != 0 {
		t.Fatalf("unacked = %d, %v", len(unacked), err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamDefaultCreateDetachesContext(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema)
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	cancel()
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	if _, err := st.IngestBatchOffset(batch); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-fake.received:
		if got != 2 {
			t.Fatalf("server received %d rows, want 2", got)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("timed out waiting for the asynchronously opened stream")
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamClosedBeforePreflight(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	st := publicArrowCreate(t, sdk, schema)
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	empty := batch.NewSlice(0, 0)
	defer empty.Release()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	_, validErr := st.IngestBatchOffset(batch)
	if validErr == nil || !strings.Contains(validErr.Error(), "IngestBatchOffset") || Retryable(validErr) {
		t.Fatalf("valid batch error = %v, want non-retryable closed error", validErr)
	}
	closedCause := errors.Unwrap(validErr)
	for _, tc := range []struct {
		name   string
		ingest func() (int64, error)
	}{
		{"empty batch", func() (int64, error) { return st.IngestBatchOffset(empty) }},
		{"garbage IPC", func() (int64, error) { return st.IngestIPCOffset([]byte("bad")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offset, err := tc.ingest()
			if offset != -1 || !errors.Is(err, closedCause) || Retryable(err) {
				t.Errorf("offset, error = %d, %v; want -1, %v", offset, err, closedCause)
			}
		})
	}
}

// Abort does not wait for acks, so a later Close must not report success
// while batches are unacknowledged.
func TestArrowStreamCloseAfterAbort(t *testing.T) {
	tests := []struct {
		name    string
		ack     bool
		wantErr bool
	}{
		{name: "unacknowledged", ack: false, wantErr: true},
		{name: "acknowledged", ack: true, wantErr: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sdk, _, schema := publicArrowSetup(t, tc.ack)
			st := publicArrowCreate(t, sdk, schema)
			batch := publicArrowBatch(t, schema)
			defer batch.Release()
			if _, err := st.IngestBatchOffset(batch); err != nil {
				t.Fatal(err)
			}
			if tc.ack {
				if err := st.Flush(); err != nil {
					t.Fatal(err)
				}
			}
			if err := st.Abort(); err != nil {
				t.Fatalf("Abort = %v", err)
			}
			err := st.Close()
			if !tc.wantErr {
				if err != nil {
					t.Fatalf("Close = %v, want nil", err)
				}
				return
			}
			if err == nil || Retryable(err) ||
				!strings.Contains(err.Error(), "closed with records unacknowledged") ||
				!strings.Contains(err.Error(), "stopped without a final flush") {
				t.Fatalf("Close = %v, want a non-retryable aborted error", err)
			}
			if err := st.Abort(); err != nil {
				t.Fatalf("second Abort = %v, want nil", err)
			}
		})
	}
}

// Every Close after teardown follows one rule, whether Close or Abort ran
// teardown: nil when every batch was acknowledged, else the stream's own
// failure with its own classification, else a non-retryable not-flushed error.
func TestArrowStreamCloseResultRule(t *testing.T) {
	const notFlushed = "closed with records unacknowledged"
	tests := []struct {
		name string
		// ack, failAfterBatch and blockOpen set the publicFlightServer fields.
		ack, failAfterBatch, blockOpen bool
		opts                           []StreamOption
		// flush waits for the ack before the close.
		flush bool
		// fails waits for the stream to fail before the close.
		fails bool
		// wantText is a substring of the Close error; empty means nil.
		wantText string
	}{
		{name: "healthy acked", ack: true, flush: true},
		{name: "healthy unacked", wantText: notFlushed},
		{name: "failed acked", ack: true, failAfterBatch: true, flush: true, fails: true},
		{name: "failed unacked", failAfterBatch: true, fails: true, wantText: "stream failed by test server"},
		{name: "failed first open", blockOpen: true,
			opts:  []StreamOption{WithRecoveryTimeout(25 * time.Millisecond), WithCreateRetries(0)},
			fails: true, wantText: "first open failed after"},
	}
	for _, tc := range tests {
		for _, abortFirst := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/abortFirst=%t", tc.name, abortFirst), func(t *testing.T) {
				sdk, fake, schema := publicArrowSetup(t, tc.ack)
				fake.failAfterBatch = tc.failAfterBatch
				fake.blockOpen = tc.blockOpen
				opts := append([]StreamOption{WithFlushTimeout(50 * time.Millisecond)}, tc.opts...)
				st, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t",
					NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, opts...)
				if err != nil {
					t.Fatal(err)
				}
				batch := publicArrowBatch(t, schema)
				defer batch.Release()
				if _, err := st.IngestBatchOffset(batch); err != nil {
					t.Fatal(err)
				}
				if tc.flush {
					if err := st.Flush(); err != nil {
						t.Fatalf("Flush: %v", err)
					}
				}
				// failure is the stream's own failure, as Flush reports it.
				var failure error
				if tc.fails {
					for deadline := time.Now().Add(5 * time.Second); !st.IsClosed(); {
						if time.Now().After(deadline) {
							t.Fatal("stream did not fail")
						}
						time.Sleep(time.Millisecond)
					}
					if !tc.flush {
						failure = st.Flush()
					}
				}

				var results []error
				if abortFirst {
					_ = st.Abort()
				} else {
					results = append(results, st.Close())
					_ = st.Abort()
				}
				results = append(results, st.Close(), st.Close())
				for i, err := range results {
					if tc.wantText == "" {
						if err != nil {
							t.Fatalf("Close %d = %v, want nil", i, err)
						}
						continue
					}
					if err == nil || !strings.Contains(err.Error(), tc.wantText) {
						t.Fatalf("Close %d = %v, want an error with %q", i, err, tc.wantText)
					}
					// A Close that ran teardown names how its flush ended; an
					// Abort did not flush.
					if tc.wantText == notFlushed {
						how := "final flush: " + context.DeadlineExceeded.Error()
						if abortFirst {
							how = "stopped without a final flush"
						}
						if !strings.Contains(err.Error(), how) {
							t.Fatalf("Close %d = %v, want an error with %q", i, err, how)
						}
					}
					if failure == nil {
						if Retryable(err) {
							t.Fatalf("Close %d = %v, want non-retryable", i, err)
						}
					} else if Retryable(err) != Retryable(failure) {
						t.Fatalf("Close %d retryable = %t, want %t as the failure %v",
							i, Retryable(err), Retryable(failure), failure)
					}
					if err.Error() != results[0].Error() {
						t.Fatalf("Close %d = %v, want the same result as %v", i, err, results[0])
					}
				}
			})
		}
	}
}

func TestArrowStreamAbortAndReplay(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, false)
	st := publicArrowCreate(t, sdk, schema)
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		if _, err := st.IngestBatchOffset(batch); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < 2; i++ {
		select {
		case <-fake.received:
		case <-time.After(10 * time.Second):
			t.Fatal("timed out waiting for Arrow batch")
		}
	}
	if _, err := st.GetUnackedBatches(); err == nil || Retryable(err) {
		t.Fatalf("active unacked: %v", err)
	}
	if err := st.Abort(); err != nil {
		t.Fatal(err)
	}
	first, err := st.GetUnackedBatches()
	if err != nil || len(first) != 2 {
		t.Fatalf("unacked = %d, %v", len(first), err)
	}
	second, err := st.GetUnackedBatches()
	if err != nil || len(second) != 2 {
		t.Fatalf("unacked again = %d, %v", len(second), err)
	}
	first[0][0] ^= 0xff
	if bytes.Equal(first[0], second[0]) {
		t.Fatal("snapshot aliases retained bytes")
	}
	otherSDK, _, _ := publicArrowSetup(t, true)
	replay := publicArrowCreate(t, otherSDK, schema)
	for _, payload := range second {
		if _, err := replay.IngestIPCOffset(payload); err != nil {
			t.Fatal(err)
		}
	}
	if err := replay.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := replay.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamPartialAckUnackedSuffix(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, false)
	fake.partial = true
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, WithWaitForReady(), WithRecovery(RecoveryDisabled))
	if err != nil {
		t.Fatal(err)
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for _, item := range []arrow.RecordBatch{batch} {
		if _, err := st.IngestBatchOffset(item); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(); err == nil {
		t.Fatal("flush succeeded after terminal error")
	}
	unacked, err := st.GetUnackedBatches()
	if err != nil || len(unacked) != 1 {
		t.Fatalf("unacked = %d, %v", len(unacked), err)
	}
	r, err := ipc.NewReader(bytes.NewReader(unacked[0]))
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	if !r.Next() {
		t.Fatalf("read suffix: %v", r.Err())
	}
	col := r.RecordBatch().Column(0).(*array.Int64)
	if col.Len() != 1 || col.Value(0) != 2 {
		t.Fatalf("suffix = %v", col)
	}
	if err := st.Close(); err == nil {
		t.Fatal("close succeeded after terminal error")
	}
	_, validErr := st.IngestBatchOffset(batch)
	if validErr == nil || !strings.Contains(validErr.Error(), "test rejection") || Retryable(validErr) {
		t.Fatalf("valid batch error = %v, want terminal rejection", validErr)
	}
	empty := batch.NewSlice(0, 0)
	defer empty.Release()
	for _, tc := range []struct {
		name   string
		ingest func() (int64, error)
	}{
		{"empty batch", func() (int64, error) { return st.IngestBatchOffset(empty) }},
		{"garbage IPC", func() (int64, error) { return st.IngestIPCOffset([]byte("bad")) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			offset, err := tc.ingest()
			if offset != -1 || !errors.Is(err, errors.Unwrap(validErr)) || Retryable(err) {
				t.Errorf("offset, error = %d, %v; want -1, %v", offset, err, validErr)
			}
		})
	}
}

func TestArrowStreamOptionMapping(t *testing.T) {
	callback := &arrowAckObserver{offsets: make(chan int64, 1)}
	paused := 11 * time.Second
	retries := 3
	tests := []struct {
		name   string
		option StreamOption
		check  func(*testing.T, stream.Config)
	}{
		{"WithRecovery", WithRecovery(RecoveryDisabled), func(t *testing.T, cfg stream.Config) {
			if cfg.Recovery != RecoveryDisabled {
				t.Fatalf("Recovery = %v", cfg.Recovery)
			}
		}},
		{"WithMaxInflight", WithMaxInflight(17), func(t *testing.T, cfg stream.Config) {
			if cfg.MaxInflight != 17 {
				t.Fatalf("MaxInflight = %d", cfg.MaxInflight)
			}
		}},
		{"WithMaxBufferedPayloadBytes", WithMaxBufferedPayloadBytes(70 * 1024 * 1024), func(t *testing.T, cfg stream.Config) {
			if cfg.MaxBufferedPayloadBytes != 70*1024*1024 {
				t.Fatalf("MaxBufferedPayloadBytes = %d", cfg.MaxBufferedPayloadBytes)
			}
		}},
		{"WithRecoveryRetries", WithRecoveryRetries(8), func(t *testing.T, cfg stream.Config) {
			if cfg.RecoveryRetries != 8 {
				t.Fatalf("RecoveryRetries = %d", cfg.RecoveryRetries)
			}
		}},
		{"WithCreateRetries", WithCreateRetries(retries), func(t *testing.T, cfg stream.Config) {
			if cfg.CreateRetries == nil || *cfg.CreateRetries != retries {
				t.Fatalf("CreateRetries = %v", cfg.CreateRetries)
			}
		}},
		{"WithRecoveryTimeout", WithRecoveryTimeout(19 * time.Second), func(t *testing.T, cfg stream.Config) {
			if cfg.RecoveryTimeout != 19*time.Second {
				t.Fatalf("RecoveryTimeout = %v", cfg.RecoveryTimeout)
			}
		}},
		{"WithRecoveryBackoff", WithRecoveryBackoff(3 * time.Second), func(t *testing.T, cfg stream.Config) {
			if cfg.RecoveryBackoff != 3*time.Second {
				t.Fatalf("RecoveryBackoff = %v", cfg.RecoveryBackoff)
			}
		}},
		{"WithLackOfAckTimeout", WithLackOfAckTimeout(43 * time.Second), func(t *testing.T, cfg stream.Config) {
			if cfg.LackOfAckTimeout != 43*time.Second {
				t.Fatalf("LackOfAckTimeout = %v", cfg.LackOfAckTimeout)
			}
		}},
		{"WithFlushTimeout", WithFlushTimeout(9 * time.Minute), func(t *testing.T, cfg stream.Config) {
			if cfg.FlushTimeout != 9*time.Minute {
				t.Fatalf("FlushTimeout = %v", cfg.FlushTimeout)
			}
		}},
		{"WithMaxPayloadBytes", WithMaxPayloadBytes(200_000), func(t *testing.T, cfg stream.Config) {
			if cfg.MaxPayloadBytes != 200_000 {
				t.Fatalf("MaxPayloadBytes = %d", cfg.MaxPayloadBytes)
			}
		}},
		{"WithStreamPausedMaxWait", WithStreamPausedMaxWait(paused), func(t *testing.T, cfg stream.Config) {
			if cfg.StreamPausedMaxWait == nil || *cfg.StreamPausedMaxWait != paused {
				t.Fatalf("StreamPausedMaxWait = %v", cfg.StreamPausedMaxWait)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			cfg, _, _, _, err := arrowStreamConfig([]StreamOption{tc.option})
			if err != nil {
				t.Fatal(err)
			}
			tc.check(t, cfg)
		})
	}

	cfg, codec, _, _, err := arrowStreamConfig(nil)
	if err != nil || cfg.MaxInflight != 1000 || cfg.MaxBufferedPayloadBytes != 64*1024*1024 || cfg.MaxPayloadBytes != 10*1024*1024-64*1024 || cfg.MaxBatchRecords != 100_000 || cfg.Recovery != RecoveryEnabled || cfg.RecoveryRetries != 4 || cfg.RecoveryTimeout != 15*time.Second || cfg.RecoveryBackoff != 2*time.Second || cfg.LackOfAckTimeout != time.Minute || cfg.FlushTimeout != 5*time.Minute || codec.Compression != arrowproto.CompressionZstd {
		t.Fatalf("defaults = %+v, %+v, %v", cfg, codec, err)
	}
	cfg, _, _, _, err = arrowStreamConfig([]StreamOption{WithMaxInflight(0)})
	if err != nil || cfg.MaxInflight != 1000 {
		t.Fatalf("non-positive Arrow MaxInflight = %d, %v; want 1000", cfg.MaxInflight, err)
	}
	cfg, _, _, _, err = arrowStreamConfig([]StreamOption{WithCreateRetries(2), WithCreateRetries(-1)})
	if err != nil || cfg.CreateRetries != nil {
		t.Fatalf("negative WithCreateRetries did not clear the override: %+v, %v", cfg.CreateRetries, err)
	}
	cfg, _, _, _, err = arrowStreamConfig([]StreamOption{WithMaxPayloadBytes(-1)})
	if err != nil || cfg.MaxPayloadBytes >= 0 {
		t.Fatalf("negative WithMaxPayloadBytes should keep the default: %d, %v", cfg.MaxPayloadBytes, err)
	}
	waitCfg, _, wait, gotCallback, err := arrowStreamConfig([]StreamOption{WithWaitForReady(), WithAckCallback(callback)})
	if err != nil || !wait || gotCallback != callback {
		t.Fatalf("wait/callback = %t, %p, %v (config %+v)", wait, gotCallback, err, waitCfg)
	}

	for _, tc := range []struct {
		compression ArrowCompression
		want        arrowproto.Compression
	}{{ArrowCompressionLZ4, arrowproto.CompressionLZ4}, {ArrowCompressionNone, arrowproto.CompressionNone}} {
		_, got, _, _, err := arrowStreamConfig([]StreamOption{WithArrowCompression(tc.compression)})
		if err != nil || got.Compression != tc.want {
			t.Fatalf("compression %d = %v, %v; want %v", tc.compression, got.Compression, err, tc.want)
		}
	}

	for _, tc := range []struct {
		name string
		opt  StreamOption
		want string
	}{{"WithJSON", WithJSON(), "WithJSON"}, {"WithProto", WithProto(nil), "WithProto"}, {"WithMaxBatchRecords", WithMaxBatchRecords(7), "WithMaxBatchRecords"}} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			_, _, _, _, err := arrowStreamConfig([]StreamOption{tc.opt})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want option name %q", err, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		opt  StreamOption
		want string
	}{{"payload-below-minimum", WithMaxPayloadBytes(128), "at least 129"}, {"buffer-below-minimum", WithMaxBufferedPayloadBytes(65_631), "at least 65632"}} {
		t.Run("reject/"+tc.name, func(t *testing.T) {
			_, _, _, _, err := arrowStreamConfig([]StreamOption{tc.opt})
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
	for _, tc := range []struct {
		name string
		opt  StreamOption
		want int
	}{{"payload-minimum", WithMaxPayloadBytes(129), 129}, {"buffer-minimum", WithMaxBufferedPayloadBytes(65_632), 65_632}} {
		t.Run("accept/"+tc.name, func(t *testing.T) {
			cfg, _, _, _, err := arrowStreamConfig([]StreamOption{tc.opt})
			if err != nil {
				t.Fatal(err)
			}
			if tc.name == "payload-minimum" && cfg.MaxPayloadBytes != tc.want {
				t.Fatalf("MaxPayloadBytes = %d", cfg.MaxPayloadBytes)
			}
			if tc.name == "buffer-minimum" && cfg.MaxBufferedPayloadBytes != int64(tc.want) {
				t.Fatalf("MaxBufferedPayloadBytes = %d", cfg.MaxBufferedPayloadBytes)
			}
		})
	}
}

func TestArrowStreamInvalidOptions(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	provider := NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
	tests := []struct {
		name    string
		schema  *arrow.Schema
		options []StreamOption
		want    string
	}{
		{"schema", nil, nil, "schema is required"},
		{"compression", schema, []StreamOption{WithArrowCompression(99)}, "WithArrowCompression value is invalid"},
		{"payload", schema, []StreamOption{WithMaxPayloadBytes(128)}, "WithMaxPayloadBytes must be at least 129 for Arrow streams"},
		{"buffer", schema, []StreamOption{WithMaxBufferedPayloadBytes(65_631)}, "WithMaxBufferedPayloadBytes must be at least 65632 for Arrow streams"},
		{"WithJSON", schema, []StreamOption{WithJSON()}, "WithJSON is not supported for Arrow streams"},
		{"WithProto", schema, []StreamOption{WithProto(nil)}, "WithProto is not supported for Arrow streams"},
		{"WithMaxBatchRecords", schema, []StreamOption{WithMaxBatchRecords(4)}, "WithMaxBatchRecords is not supported for Arrow streams"},
		{"all rejected options", schema, []StreamOption{WithMaxBatchRecords(4), WithJSON(), WithJSON()}, "WithJSON, WithMaxBatchRecords are not supported for Arrow streams"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t", provider, tc.schema, tc.options...)
			want := "zerobus: CreateArrowStreamWithProvider: " + tc.want
			if err == nil || err.Error() != want || Retryable(err) {
				t.Fatalf("error = %v, want non-retryable %q", err, want)
			}
		})
	}
	for _, option := range []StreamOption{WithJSON(), WithProto(nil)} {
		_, err := sdk.CreateStreamWithProvider(context.Background(), "c.s.t", provider, option, WithArrowCompression(ArrowCompressionLZ4))
		if err == nil || !strings.Contains(err.Error(), "WithArrowCompression is only supported for Arrow streams") || Retryable(err) {
			t.Fatalf("proto/JSON create with Arrow option = %v", err)
		}
	}
	st := publicArrowCreate(t, sdk, schema)
	if _, err := st.IngestBatchOffset(nil); err == nil || Retryable(err) || !strings.Contains(err.Error(), "RecordBatch is required") {
		t.Fatalf("nil batch: %v", err)
	}
	if _, err := st.IngestIPCOffset([]byte("bad")); err == nil || Retryable(err) {
		t.Fatalf("bad IPC: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

type arrowAckObserver struct{ offsets chan int64 }

func (o *arrowAckObserver) OnAck(offset int64)       { o.offsets <- offset }
func (o *arrowAckObserver) OnError(_ int64, _ error) { o.offsets <- -1 }

func TestArrowStreamCallbackAndDefaults(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	obs := &arrowAckObserver{offsets: make(chan int64, 2)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, WithWaitForReady(), WithAckCallback(obs))
	if err != nil {
		t.Fatal(err)
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		if _, err := st.IngestBatchOffset(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	for i := int64(0); i < 2; i++ {
		select {
		case got := <-obs.offsets:
			if got != i {
				t.Fatalf("callback = %d, want %d", got, i)
			}
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		}
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamSharedConnection(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	conn, err := sdk.dialConn()
	if err != nil {
		t.Fatal(err)
	}
	sdk.conn = conn
	sdk.connectionPerStream = false
	first := publicArrowCreate(t, sdk, schema)
	second := publicArrowCreate(t, sdk, schema)
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		if _, err := second.IngestBatchOffset(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := second.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := second.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamOAuth(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, true)
	tokenServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/oidc/v1/token" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, `{"access_token":"minted-token","expires_in":3600}`)
	}))
	defer tokenServer.Close()
	sdk.ucEndpoint = tokenServer.URL
	sdk.httpClient = tokenServer.Client()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStream(ctx, "c.s.t", "client", "secret", schema, WithWaitForReady())
	if err != nil {
		t.Fatal(err)
	}
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	for i := 0; i < 2; i++ {
		if _, err := st.IngestBatchOffset(batch); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	if got := <-fake.headers; got != "Bearer minted-token" {
		t.Fatalf("authorization = %q", got)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestArrowStreamSDKClose(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	st := publicArrowCreate(t, sdk, schema)
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	if !st.IsClosed() {
		t.Fatal("SDK.Close left Arrow stream open")
	}
	if _, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema); err == nil || Retryable(err) {
		t.Fatalf("create after close: %v", err)
	}
}

func TestArrowStreamWaitForNegativeOffset(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	st := publicArrowCreate(t, sdk, schema)
	defer st.Close()
	for _, tc := range []struct {
		name string
		wait func() error
	}{
		{"WaitForOffset", func() error { return st.WaitForOffset(-1) }},
		{"WaitForOffsetContext", func() error { return st.WaitForOffsetContext(context.Background(), -1) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.wait()
			var sdkErr *Error
			if !errors.As(err, &sdkErr) || sdkErr.Retryable() || err.Error() != "zerobus: WaitForOffset: offset -1 is negative; offsets start at 0" {
				t.Fatalf("wait error = %v, want non-retryable negative offset error", err)
			}
		})
	}
}

func TestArrowStreamCloseAfterOpenTimeoutWithoutBatches(t *testing.T) {
	for _, tc := range []struct {
		name  string
		close func(*ArrowStream) error
	}{
		{"Close", func(st *ArrowStream) error { return st.Close() }},
		{"CloseContext", func(st *ArrowStream) error { return st.CloseContext(context.Background()) }},
		{"CloseContextCanceled", func(st *ArrowStream) error {
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			return st.CloseContext(ctx)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk, fake, schema := publicArrowSetup(t, false)
			fake.blockOpen = true
			st, err := sdk.CreateArrowStreamWithProvider(
				context.Background(), "c.s.t",
				NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
				schema, WithRecovery(RecoveryDisabled), WithRecoveryTimeout(100*time.Millisecond),
			)
			if err != nil {
				t.Fatal(err)
			}
			deadline := time.NewTimer(10 * time.Second)
			defer deadline.Stop()
			ticker := time.NewTicker(time.Millisecond)
			defer ticker.Stop()
			for !st.IsClosed() {
				select {
				case <-ticker.C:
				case <-deadline.C:
					t.Fatal("stream open did not time out")
				}
			}
			if err := tc.close(st); !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("close after open timeout = %v, want deadline exceeded", err)
			}
		})
	}
}

func TestArrowStreamCloseContext(t *testing.T) {
	for _, durable := range []bool{false, true} {
		t.Run(fmt.Sprintf("durable=%t", durable), func(t *testing.T) {
			sdk, fake, schema := publicArrowSetup(t, durable)
			st := publicArrowCreate(t, sdk, schema)
			batch := publicArrowBatch(t, schema)
			defer batch.Release()
			if _, err := st.IngestBatchOffset(batch); err != nil {
				t.Fatal(err)
			}
			if durable {
				if err := st.Flush(); err != nil {
					t.Fatal(err)
				}
			} else {
				select {
				case <-fake.received:
				case <-time.After(10 * time.Second):
					t.Fatal("batch not received")
				}
			}
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			err := st.CloseContext(ctx)
			if durable && err != nil {
				t.Fatalf("durable close = %v", err)
			}
			if !durable && !errors.Is(err, context.Canceled) {
				t.Fatalf("close = %v, want context.Canceled", err)
			}
			if !st.IsClosed() {
				t.Fatal("stream not closed")
			}
			unacked, getErr := st.GetUnackedBatches()
			want := 1
			if durable {
				want = 0
			}
			if getErr != nil || len(unacked) != want {
				t.Fatalf("unacked = %d, %v; want %d", len(unacked), getErr, want)
			}
			again := st.Close()
			if durable && again != nil || !durable && !errors.Is(again, context.Canceled) {
				t.Fatalf("second close = %v; first = %v", again, err)
			}
		})
	}
}

// stallingCloser wraps the real connection closer. Close blocks until release
// is closed, then closes the real connection and returns err. coreClosed
// records whether the stream's core had ended when Close ran.
type stallingCloser struct {
	inner      io.Closer
	stream     *ArrowStream
	err        error
	closes     atomic.Int32
	coreClosed atomic.Bool
	closing    chan struct{}
	release    chan struct{}
}

func (c *stallingCloser) Close() error {
	if c.closes.Add(1) == 1 {
		c.coreClosed.Store(c.stream.IsClosed())
		close(c.closing)
	}
	<-c.release
	_ = c.inner.Close()
	return c.err
}

// Abort reports the error from closing a dedicated connection even when every
// batch was acknowledged; a later Close keeps its nil result.
func TestArrowStreamAbortReportsConnectionCloseError(t *testing.T) {
	closeFailed := errors.New("connection close failed")
	sdk, _, schema := publicArrowSetup(t, true)
	st, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t",
		NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, WithWaitForReady())
	if err != nil {
		t.Fatal(err)
	}
	if st.conn == nil {
		t.Fatal("stream has no dedicated connection")
	}
	conn := &stallingCloser{inner: st.conn, stream: st, err: closeFailed, closing: make(chan struct{}), release: make(chan struct{})}
	close(conn.release)
	st.conn = conn
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	if _, err := st.IngestBatchOffset(batch); err != nil {
		t.Fatal(err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := st.Abort(); !errors.Is(err, closeFailed) {
		t.Fatalf("Abort = %v, want %v", err, closeFailed)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close after Abort = %v, want nil", err)
	}
}

// A CloseContext while another close closes the connection leaves the
// connection to that close. If its ctx ends first, it returns the ctx error and
// the stream stays registered. With a live ctx, it returns the close result: a
// connection close error joins a not-flushed result but does not turn a clean
// result into an error. The connection closes once.
func TestArrowStreamConcurrentCloseContextStopsAtCtx(t *testing.T) {
	closeFailed := errors.New("connection close failed")
	for _, tc := range []struct {
		name     string
		closeErr error
		ctxEnds  bool
		// unacked queues a batch the server never acknowledges.
		unacked bool
		// want is wrapped by every close result after teardown; nil means nil.
		want error
	}{
		{name: "ctx ends first", ctxEnds: true},
		{name: "acked close ignores the connection error", closeErr: closeFailed},
		{name: "unacked close joins the connection error", closeErr: closeFailed, unacked: true, want: closeFailed},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk, _, schema := publicArrowSetup(t, !tc.unacked)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t",
				NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema,
				WithWaitForReady(), WithFlushTimeout(50*time.Millisecond))
			if err != nil {
				t.Fatal(err)
			}
			if st.conn == nil {
				t.Fatal("stream has no dedicated connection")
			}
			if tc.unacked {
				batch := publicArrowBatch(t, schema)
				defer batch.Release()
				if _, err := st.IngestBatchOffset(batch); err != nil {
					t.Fatal(err)
				}
			}
			conn := &stallingCloser{inner: st.conn, stream: st, err: tc.closeErr, closing: make(chan struct{}), release: make(chan struct{})}
			st.conn = conn
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(conn.release) }) }
			defer release()
			first := make(chan error, 1)
			go func() { first <- st.Close() }()
			select {
			case <-conn.closing:
			case <-time.After(10 * time.Second):
				t.Fatal("first close did not reach the connection close")
			}
			closeCtx, closeCancel := context.WithCancel(context.Background())
			if tc.ctxEnds {
				closeCtx, closeCancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
			}
			defer closeCancel()
			second := make(chan error, 1)
			go func() { second <- st.CloseContext(closeCtx) }()
			if tc.ctxEnds {
				select {
				case err := <-second:
					if !errors.Is(err, context.DeadlineExceeded) {
						t.Fatalf("second close = %v, want context.DeadlineExceeded", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("second CloseContext did not stop at its ctx")
				}
				if n := sdk.OpenStreamCount(); n != 1 {
					t.Fatalf("open streams after the timed-out close = %d, want 1", n)
				}
			}
			release()
			check := func(which string, err error) {
				t.Helper()
				if tc.want == nil {
					if err != nil {
						t.Fatalf("%s = %v, want nil", which, err)
					}
					return
				}
				if !errors.Is(err, tc.want) || Retryable(err) ||
					!strings.Contains(err.Error(), "closed with records unacknowledged") ||
					!strings.Contains(err.Error(), "final flush: "+context.DeadlineExceeded.Error()) {
					t.Fatalf("%s = %v, want a non-retryable not-flushed error with %v", which, err, tc.want)
				}
			}
			check("first close", <-first)
			if !tc.ctxEnds {
				select {
				case err := <-second:
					check("second close", err)
				case <-time.After(10 * time.Second):
					t.Fatal("second CloseContext did not return after the connection close")
				}
			}
			if n := conn.closes.Load(); n != 1 {
				t.Fatalf("connection closes = %d, want 1", n)
			}
			if !conn.coreClosed.Load() {
				t.Fatal("connection closed before the core ended")
			}
			if n := sdk.OpenStreamCount(); n != 0 {
				t.Fatalf("open streams after close = %d, want 0", n)
			}
			check("close after the first close", st.Close())
		})
	}
}

// SDK.Close during a Close that flushes a batch leaves the stream to that
// close and returns the stream's failure, here none. The connection closes once, after the core
// ended, so a recovery cannot dial a connection that nobody closes.
func TestArrowStreamSDKCloseDuringFlushingClose(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, false)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, WithWaitForReady(), WithFlushTimeout(300*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	conn := &stallingCloser{inner: st.conn, stream: st, closing: make(chan struct{}), release: make(chan struct{})}
	close(conn.release)
	st.conn = conn
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	if _, err := st.IngestBatchOffset(batch); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fake.received:
	case <-time.After(10 * time.Second):
		t.Fatal("batch not received")
	}
	first := make(chan error, 1)
	go func() { first <- st.Close() }()
	// Wait until the close owns the stream: a later ingest is rejected.
	for deadline := time.Now().Add(5 * time.Second); ; {
		if _, err := st.IngestBatchOffset(batch); err != nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("close did not start")
		}
		time.Sleep(time.Millisecond)
	}
	sdkDone := make(chan error, 1)
	go func() { sdkDone <- sdk.Close() }()
	for sdk.OpenStreamCount() != 0 {
		time.Sleep(time.Millisecond)
	}
	select {
	case <-conn.closing:
		if !conn.coreClosed.Load() {
			t.Fatal("SDK.Close closed the connection under the flushing close")
		}
	case <-time.After(100 * time.Millisecond):
	}
	if err := <-first; !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("close = %v, want the flush timeout", err)
	}
	// The stream did not fail, so SDK.Close reports no error.
	if err := <-sdkDone; err != nil {
		t.Fatalf("SDK.Close = %v, want nil", err)
	}
	if n := conn.closes.Load(); n != 1 {
		t.Fatalf("connection closes = %d, want 1", n)
	}
	if !conn.coreClosed.Load() {
		t.Fatal("connection closed before the core ended")
	}
}

func TestArrowStreamCloseContextDurableDuringTeardown(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, false)
	fake.ackOnEOF = true
	st := publicArrowCreate(t, sdk, schema)
	batch := publicArrowBatch(t, schema)
	defer batch.Release()
	if _, err := st.IngestBatchOffset(batch); err != nil {
		t.Fatal(err)
	}
	select {
	case <-fake.received:
	case <-time.After(10 * time.Second):
		t.Fatal("batch not received")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := st.CloseContext(ctx); err != nil {
		t.Fatalf("close after final ack: %v", err)
	}
	unacked, err := st.GetUnackedBatches()
	if err != nil || len(unacked) != 0 {
		t.Fatalf("unacked = %d, %v", len(unacked), err)
	}
}
