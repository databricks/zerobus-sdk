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
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/flight"
	flightpb "github.com/apache/arrow-go/v18/arrow/flight/gen/flight"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/internal/arrowproto"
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
	ack      bool
	partial  bool
	received chan int64
	headers  chan string
}

func (s *publicFlightServer) DoPut(rpc flight.FlightService_DoPutServer) error {
	md, _ := metadata.FromIncomingContext(rpc.Context())
	s.headers <- strings.Join(md.Get("authorization"), ",")
	schema, err := rpc.Recv()
	if err != nil {
		return err
	}
	if err := rpc.Send(&flight.PutResult{AppMetadata: []byte(`{"ack_up_to_offset":-1,"ack_up_to_records":0}`)}); err != nil {
		return err
	}
	var rows, offset int64
	for {
		frame, err := rpc.Recv()
		if err == io.EOF {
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
		offset++
	}
}

func publicArrowSetup(t *testing.T, ack bool) (*SDK, *publicFlightServer, *arrow.Schema) {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	fake := &publicFlightServer{ack: ack, received: make(chan int64, 16), headers: make(chan string, 16)}
	flight.RegisterFlightServiceServer(server, fake)
	done := make(chan struct{})
	go func() { defer close(done); _ = server.Serve(lis) }()
	t.Cleanup(func() { server.Stop(); <-done })
	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///bufnet", transport.WithGRPCDialOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) })))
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
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, &ArrowStreamOptions{WaitForReady: true})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

func TestArrowStreamIngestFlushClose(t *testing.T) {
	sdk, fake, schema := publicArrowSetup(t, true)
	st := publicArrowCreate(t, sdk, schema)
	if st.ID() == "" || st.ServerID() != "flight-stream" {
		t.Fatalf("stream IDs = %q, %q", st.ID(), st.ServerID())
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
		if n := <-fake.received; n != 2 {
			t.Fatalf("rows = %d", n)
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
	if unacked, err := st.GetUnackedIPC(); err != nil || len(unacked) != 0 {
		t.Fatalf("unacked = %d, %v", len(unacked), err)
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
	if validErr == nil || validErr.Error() != "zerobus: IngestBatchOffset: stream: buffer closed" || Retryable(validErr) {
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
		<-fake.received
	}
	if _, err := st.GetUnackedIPC(); err == nil || Retryable(err) {
		t.Fatalf("active unacked: %v", err)
	}
	if err := st.Abort(); err != nil {
		t.Fatal(err)
	}
	first, err := st.GetUnackedIPC()
	if err != nil || len(first) != 2 {
		t.Fatalf("unacked = %d, %v", len(first), err)
	}
	second, err := st.GetUnackedIPC()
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
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, &ArrowStreamOptions{WaitForReady: true, Recovery: RecoveryDisabled})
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
	unacked, err := st.GetUnackedIPC()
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

func TestArrowStreamInvalidOptions(t *testing.T) {
	sdk, _, schema := publicArrowSetup(t, true)
	provider := NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})
	negative := -1
	pause := -time.Second
	tests := []struct {
		name    string
		schema  *arrow.Schema
		options *ArrowStreamOptions
		want    string
	}{
		{"schema", nil, nil, "schema is required"},
		{"compression", schema, &ArrowStreamOptions{Compression: 99}, "Compression is invalid"},
		{"payload", schema, &ArrowStreamOptions{MaxPayloadBytes: 128}, "MaxPayloadBytes must be zero or at least 129"},
		{"buffer", schema, &ArrowStreamOptions{MaxBufferedPayloadBytes: 65599}, "MaxBufferedPayloadBytes must be at least 65600 when set"},
		{"recovery", schema, &ArrowStreamOptions{Recovery: 99}, "Recovery is invalid"},
		{"retries", schema, &ArrowStreamOptions{CreateRetries: &negative}, "CreateRetries must be non-negative"},
		{"pause", schema, &ArrowStreamOptions{StreamPausedMaxWait: &pause}, "StreamPausedMaxWait must be non-negative"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t", provider, tc.schema, tc.options)
			want := "zerobus: CreateArrowStreamWithProvider: " + tc.want
			if err == nil || err.Error() != want || Retryable(err) {
				t.Fatalf("error = %v, want non-retryable %q", err, want)
			}
		})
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
	var options *ArrowStreamOptions
	cfg, codec, err := options.config()
	if err != nil || cfg.MaxInflight != 1000 || cfg.MaxBufferedPayloadBytes != 64*1024*1024 || cfg.Recovery != RecoveryEnabled || cfg.RecoveryRetries != 4 || cfg.RecoveryTimeout != 15*time.Second || cfg.RecoveryBackoff != 2*time.Second || cfg.LackOfAckTimeout != time.Minute || cfg.FlushTimeout != 5*time.Minute || codec.Compression != arrowproto.CompressionZstd {
		t.Fatalf("defaults = %+v, %+v, %v", cfg, codec, err)
	}
	sdk, _, schema := publicArrowSetup(t, true)
	obs := &arrowAckObserver{offsets: make(chan int64, 2)}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateArrowStreamWithProvider(ctx, "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, &ArrowStreamOptions{WaitForReady: true, AckCallback: obs})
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
	st, err := sdk.CreateArrowStream(ctx, "c.s.t", "client", "secret", schema, &ArrowStreamOptions{WaitForReady: true})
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
	if _, err := sdk.CreateArrowStreamWithProvider(context.Background(), "c.s.t", NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}), schema, nil); err == nil || Retryable(err) {
		t.Fatalf("create after close: %v", err)
	}
}
