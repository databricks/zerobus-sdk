package zerobus_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// newStreamWithUnacked returns a closed JSON stream that holds two unacked
// batches: one single record, then two records. opts are added to its
// options.
func newStreamWithUnacked(t *testing.T, opts ...zerobus.StreamOption) *zerobus.Stream {
	t.Helper()
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "old", noAcks: true}),
		"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	t.Cleanup(func() { _ = sdk.Close() })
	opts = append([]zerobus.StreamOption{zerobus.WithJSON(), zerobus.WithFlushTimeout(50 * time.Millisecond)}, opts...)
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), opts...)
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("IngestRecordOffset: %v", err)
	}
	if _, err := st.IngestRecordsOffset([][]byte{[]byte(`{"id":2}`), []byte(`{"id":3}`)}); err != nil {
		t.Fatalf("IngestRecordsOffset: %v", err)
	}
	if err := st.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want the flush timeout", err)
	}
	return st
}

func jsonBatch(req *zerobuspb.EphemeralStreamRequest) []string {
	if rec := req.GetIngestRecord(); rec != nil {
		return []string{rec.GetJsonRecord()}
	}
	return req.GetIngestRecordBatch().GetJsonBatch().GetRecords()
}

func TestRecreateStreamReplaysUnackedBatches(t *testing.T) {
	old := newStreamWithUnacked(t)

	creates := make(chan *zerobuspb.CreateIngestStreamRequest, 1)
	authorizations := make(chan []string, 1)
	ingests := make(chan *zerobuspb.EphemeralStreamRequest, 2)
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{
		streamID: "new", creates: creates, authorizations: authorizations, ingests: ingests,
	}), "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := sdk.RecreateStream(ctx, old)
	if err != nil {
		t.Fatalf("RecreateStream: %v", err)
	}
	defer st.Close()
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}

	create := <-creates
	if create.GetTableName() != "main.sales.orders" || create.GetRecordType() != zerobuspb.RecordType_JSON {
		t.Errorf("create = (%q, %v), want the old table and JSON", create.GetTableName(), create.GetRecordType())
	}
	if got := <-authorizations; len(got) != 1 || got[0] != "Bearer t" {
		t.Errorf("authorization = %q, want the old provider's header", got)
	}
	for i, want := range [][]string{{`{"id":1}`}, {`{"id":2}`, `{"id":3}`}} {
		got := jsonBatch(<-ingests)
		if len(got) != len(want) || got[0] != want[0] || got[len(got)-1] != want[len(want)-1] {
			t.Errorf("replayed batch %d = %q, want %q", i, got, want)
		}
	}
}

type recreateCallback struct{ acks chan int64 }

func (c recreateCallback) OnAck(offset int64)   { c.acks <- offset }
func (c recreateCallback) OnError(int64, error) {}

func TestRecreateStreamPreservesProtoConfig(t *testing.T) {
	descriptor := mustMarshalDescriptor(t, &descriptorpb.DescriptorProto{
		Name:  proto.String("Record"),
		Field: []*descriptorpb.FieldDescriptorProto{descriptorField("id", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64)},
	})
	wantDescriptor := append([]byte(nil), descriptor...)
	callback := recreateCallback{acks: make(chan int64, 1)}
	oldSDK := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "old", noAcks: true}), "https://example.com", "https://example.com")
	defer oldSDK.Close()
	old, err := oldSDK.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), zerobus.WithProto(descriptor),
		zerobus.WithAckCallback(callback), zerobus.WithMaxBatchRecords(1),
		zerobus.WithWaitForReady(), zerobus.WithFlushTimeout(200*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	for i := range descriptor {
		descriptor[i] = 0
	}
	if _, err := old.IngestRecordOffset([]byte{8, 1}); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want flush timeout", err)
	}
	creates := make(chan *zerobuspb.CreateIngestStreamRequest, 1)
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "new", creates: creates}), "https://example.com", "https://example.com")
	defer sdk.Close()
	st, err := sdk.RecreateStream(context.Background(), old)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if err := st.Flush(); err != nil {
		t.Fatal(err)
	}
	create := <-creates
	if create.GetRecordType() != zerobuspb.RecordType_PROTO || !bytes.Equal(create.GetDescriptorProto(), wantDescriptor) {
		t.Fatalf("create = %v, want original proto descriptor", create)
	}
	select {
	case offset := <-callback.acks:
		if offset != 0 {
			t.Fatalf("callback offset = %d, want 0", offset)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("callback did not receive replay ack")
	}
	if _, err := st.IngestRecordsOffset([][]byte{{8, 1}, {8, 2}}); !errors.Is(err, zerobus.ErrPayloadTooLarge) {
		t.Fatalf("batch error = %v, want inherited limit", err)
	}
}

func TestRecreateStreamSingleRecordAtPayloadLimit(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "s", noAcks: true}),
		"https://example.com", "https://example.com")
	defer sdk.Close()
	old, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), zerobus.WithJSON(),
		zerobus.WithMaxPayloadBytes(16), zerobus.WithFlushTimeout(50*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := old.IngestRecordOffset([]byte(`{}`)); err != nil {
		t.Fatal(err)
	}
	if err := old.Close(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Close = %v, want flush timeout", err)
	}
	st, err := sdk.RecreateStream(context.Background(), old)
	if err != nil {
		t.Fatalf("RecreateStream: %v", err)
	}
	defer st.Close()
}

func TestRecreateStreamRejectsOpenStream(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "open"}),
		"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer st.Close()
	if got, err := sdk.RecreateStream(context.Background(), st); got != nil || !errors.Is(err, zerobus.ErrStreamStillActive) || zerobus.Retryable(err) {
		t.Fatalf("RecreateStream(open stream) = (%v, %v), want a non-retryable error", got, err)
	}
	if n := sdk.OpenStreamCount(); n != 1 {
		t.Errorf("SDK tracks %d streams, want only the open one", n)
	}
}

// A failed replay stops the new stream; the old stream keeps its records for
// another try.
func TestRecreateStreamStopsNewStreamWhenReplayFails(t *testing.T) {
	old := newStreamWithUnacked(t)
	var replayConn *transport.Conn
	sdk, err := zerobus.NewWithDial(func() (*transport.Conn, error) {
		replayConn = dialEcho(t, &echoServer{streamID: "new"})
		return replayConn, nil
	}, "https://example.com", "https://example.com")
	if err != nil {
		t.Fatal(err)
	}
	defer sdk.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // admission checks the context first, so the first batch fails
	if got, err := sdk.RecreateStream(ctx, old); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("RecreateStream = (%v, %v), want context.Canceled", got, err)
	}
	if replayConn == nil {
		t.Fatal("replay did not create a dedicated connection")
	}
	if err := replayConn.Close(); err == nil {
		t.Error("replay connection was not closed")
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Errorf("SDK tracks %d streams after a failed replay, want 0", n)
	}
	if batches, err := old.GetUnackedBatches(); err != nil || len(batches) != 2 {
		t.Errorf("old GetUnackedBatches = (%d, %v), want the 2 batches", len(batches), err)
	}
}

func TestRecreateStreamRequiresStream(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{}), "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	if got, err := sdk.RecreateStream(context.Background(), nil); got != nil || err == nil || zerobus.Retryable(err) {
		t.Fatalf("RecreateStream(nil) = (%v, %v), want a non-retryable error", got, err)
	}
}

// A stream is recreated once. A second call while the first runs, or after it
// returned a stream, fails without a second replay; a failed call releases
// the claim.
func TestRecreateStreamOnlyOnce(t *testing.T) {
	old := newStreamWithUnacked(t, zerobus.WithWaitForReady())
	creates := make(chan *zerobuspb.CreateIngestStreamRequest, 3)
	ingests := make(chan *zerobuspb.EphemeralStreamRequest, 4)
	// The first create is held until its caller gives up.
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{
		streamID: "new", holdCreate: 1, creates: creates, ingests: ingests,
	}), "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	firstCtx, cancelFirst := context.WithCancel(context.Background())
	first := make(chan error, 1)
	go func() {
		_, err := sdk.RecreateStream(firstCtx, old)
		first <- err
	}()
	select {
	case <-creates: // the first call holds the claim
	case err := <-first:
		t.Fatalf("first RecreateStream returned before its create: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("first RecreateStream did not reach its create")
	}
	const inProgress = "zerobus: RecreateStream: the stream is already being recreated; use the stream that RecreateStream returns"
	if got, err := sdk.RecreateStream(context.Background(), old); got != nil ||
		!errors.Is(err, zerobus.ErrStreamRecreated) || zerobus.Retryable(err) || err.Error() != inProgress {
		t.Fatalf("concurrent RecreateStream = (%v, %v), want %q", got, err, inProgress)
	}
	cancelFirst()
	if err := <-first; !errors.Is(err, context.Canceled) {
		t.Fatalf("held RecreateStream = %v, want context.Canceled", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := sdk.RecreateStream(ctx, old)
	if err != nil {
		t.Fatalf("RecreateStream after a failed call: %v", err)
	}
	defer st.Close()
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	const done = "zerobus: RecreateStream: the stream was already recreated; recreate the stream that RecreateStream returned instead"
	if got, err := sdk.RecreateStream(ctx, old); got != nil ||
		!errors.Is(err, zerobus.ErrStreamRecreated) || err.Error() != done {
		t.Fatalf("second RecreateStream = (%v, %v), want %q", got, err, done)
	}
	if n := len(ingests); n != 2 {
		t.Errorf("server got %d replayed batches, want 2 (one replay)", n)
	}
}

// A stream that failed wakes Flush before its teardown ends. RecreateStream
// right after that Flush waits for the teardown instead of reporting the
// stream as still active. The window is short, so the test repeats it.
func TestRecreateStreamAfterFailedFlush(t *testing.T) {
	for i := range 50 {
		oldSDK := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "old", noAcks: true, endAfterCreate: 1}),
			"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
		old, err := oldSDK.CreateStreamWithProvider(context.Background(), "main.sales.orders",
			zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
			zerobus.WithJSON(), zerobus.WithRecovery(zerobus.RecoveryDisabled))
		if err != nil {
			t.Fatalf("CreateStreamWithProvider: %v", err)
		}
		if _, err := old.IngestRecordOffset([]byte(`{"id":1}`)); err != nil && !errors.Is(err, zerobus.ErrClosed) {
			t.Fatalf("IngestRecordOffset: %v", err)
		}
		if err := old.Flush(); err == nil {
			t.Fatal("Flush on a failed stream returned nil")
		}
		sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "new"}),
			"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
		st, err := sdk.RecreateStream(context.Background(), old)
		if err != nil {
			t.Fatalf("iteration %d: RecreateStream after a failed Flush: %v", i, err)
		}
		_ = st.Close()
		_ = sdk.Close()
		_ = oldSDK.Close()
	}
}

// secretProvider is a value-type provider, so printing it prints its fields.
type secretProvider struct{ token string }

func (p secretProvider) GetHeaders(context.Context, string) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + p.token}, nil
}
func (secretProvider) Invalidate(context.Context, string) {}

func TestStreamPrintDoesNotShowProvider(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "print"}),
		"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		secretProvider{token: "s3cr3t-token"}, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer st.Close()
	for _, format := range []string{"%v", "%+v", "%#v"} {
		if got := fmt.Sprintf(format, st); strings.Contains(got, "s3cr3t-token") {
			t.Errorf("fmt %s of a Stream shows the provider secret: %s", format, got)
		}
	}
}
