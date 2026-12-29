package zerobus_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// newStreamWithUnacked returns a closed JSON stream that holds two unacked
// batches: one single record, then two records.
func newStreamWithUnacked(t *testing.T) *zerobus.Stream {
	t.Helper()
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "old", noAcks: true}),
		"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	t.Cleanup(func() { _ = sdk.Close() })
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
		zerobus.WithJSON(), zerobus.WithFlushTimeout(50*time.Millisecond))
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
	if got, err := sdk.RecreateStream(context.Background(), st); got != nil || err == nil || zerobus.Retryable(err) {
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
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "new"}),
		"https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // admission checks the context first, so the first batch fails
	if got, err := sdk.RecreateStream(ctx, old); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("RecreateStream = (%v, %v), want context.Canceled", got, err)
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
