package zerobus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestStreamStatsAfterAcks(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stats-acks"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if got := stream.Stats(); got.LastAckedOffset != nil || got.RecordsInFlight != 0 {
		t.Fatalf("fresh Stats = %+v", got)
	}
	for range 3 {
		if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
			t.Fatal(err)
		}
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	if err := stream.Close(); err != nil {
		t.Fatal(err)
	}
	// Stats stays readable after Close.
	got := stream.Stats()
	if got.RecordsInFlight != 0 || got.LastAckedOffset == nil || *got.LastAckedOffset != 2 {
		t.Fatalf("Stats after Close = %+v, want 0 in flight and offset 2", got)
	}
	if got.Reconnects != 0 || got.LastError != nil || got.CallbackPanics != 0 {
		t.Fatalf("Stats after Close = %+v, want no reconnects, errors or panics", got)
	}
}

func TestStreamStatsRecordsReconnectAndRetryableError(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stats-reconnect", endAfterCreate: 1})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithRecoveryBackoff(time.Millisecond))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer stream.Close()
	waitFor(t, func() bool { return stream.Stats().Reconnects == 1 }, "one reconnect")

	got := stream.Stats()
	if got.LastError == nil {
		t.Fatal("LastError = nil after a lost stream")
	}
	if !got.LastError.Retryable || got.LastError.Time.IsZero() {
		t.Fatalf("LastError = %+v, want a retryable error with a time", got.LastError)
	}
	if !strings.Contains(got.LastError.Message, "stream ended by test server") {
		t.Fatalf("LastError.Message = %q", got.LastError.Message)
	}
	if code, ok := got.LastError.GRPCCode(); !ok || code != uint32(codes.Unavailable) {
		t.Fatalf("GRPCCode() = %d, %v; want Unavailable", code, ok)
	}
	if _, ok := got.LastError.RetryDelay(); ok {
		t.Fatal("RetryDelay() reported a server hint the server never sent")
	}
	var sdkErr *zerobus.Error
	if !errors.As(got.LastError.Err, &sdkErr) || !sdkErr.Retryable() {
		t.Fatalf("Err = %v, want a retryable *zerobus.Error", got.LastError.Err)
	}

	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	if got := stream.Stats(); got.LastAckedOffset == nil || *got.LastAckedOffset != 0 || got.RecordsInFlight != 0 {
		t.Fatalf("Stats after recovery = %+v, want offset 0 acknowledged", got)
	}
}

func TestStreamStatsRecordsTerminalError(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stats-terminal", endAfterCreate: 1})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithRecovery(zerobus.RecoveryDisabled))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer stream.Close()
	waitFor(t, stream.IsClosed, "terminal failure")

	got := stream.Stats()
	if got.LastError == nil || !strings.Contains(got.LastError.Message, "stream ended by test server") {
		t.Fatalf("LastError = %+v, want the terminal cause", got.LastError)
	}
	if got.Reconnects != 0 {
		t.Fatalf("Reconnects = %d, want 0 with recovery disabled", got.Reconnects)
	}
}

func TestStreamStatsCountsCallbackPanics(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stats-panic"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithAckCallback(panickingAckCallback{}))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer stream.Close()
	if _, err := stream.IngestRecordOffsetContext(ctx, []byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := stream.FlushContext(ctx); err != nil {
		t.Fatal(err)
	}
	waitFor(t, func() bool { return stream.Stats().CallbackPanics == 1 }, "one recovered callback panic")
}

type panickingAckCallback struct{}

func (panickingAckCallback) OnAck(int64)          { panic("ack callback panic") }
func (panickingAckCallback) OnError(int64, error) {}
