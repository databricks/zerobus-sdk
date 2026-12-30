package zerobus_test

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func checkErrorValue(t *testing.T, err, target error, wantMessage string) {
	t.Helper()
	if !errors.Is(err, target) || err.Error() != wantMessage {
		t.Fatalf("error = %v, want %v with message %q", err, target, wantMessage)
	}
}

func checkNotRetryable(t *testing.T, err error) {
	t.Helper()
	if zerobus.Retryable(err) {
		t.Fatalf("error is retryable: %v", err)
	}
}

// Payload, active stream, offset, watermark and header retry classification is
// addressed in #1593 and #1650.

func TestPublicStreamErrorValues(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "s"}), "https://example.com", "https://example.com")
	t.Cleanup(func() { _ = sdk.Close() })
	st, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithMaxBatchRecords(1))
	if err != nil {
		t.Fatal(err)
	}
	_, err = st.GetUnackedRecords()
	checkErrorValue(t, err, zerobus.ErrStreamStillActive, "zerobus: GetUnackedRecords: stream: cannot get unacked records from an active stream")
	_, err = st.IngestRecordsOffset([][]byte{[]byte(`{}`), []byte(`{}`)})
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "zerobus: IngestRecordsOffset: stream: ingest payload too large: 2 records exceeds MaxBatchRecords=1")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = st.IngestRecordOffset([]byte(`{}`))
	checkErrorValue(t, err, zerobus.ErrClosed, "zerobus: IngestRecordOffset: stream: buffer closed")
	checkNotRetryable(t, err)
	err = st.WaitForOffset(0)
	checkErrorValue(t, err, zerobus.ErrClosed, "zerobus: WaitForOffset: stream: closed before offset was acknowledged")
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), zerobus.WithJSON())
	checkErrorValue(t, err, zerobus.ErrClosed, "zerobus: CreateStreamWithProvider: SDK is closed")
	checkNotRetryable(t, err)
}

func TestPublicInvalidArgumentValues(t *testing.T) {
	_, err := zerobus.New("", "")
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: New: zerobusEndpoint is required")
	checkNotRetryable(t, err)
	_, err = zerobus.New("example.com", "", zerobus.WithProducerID("bad id"))
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: New: producer_id contains the byte 0x20; only ASCII letters, digits and !#$%&'*+-.^_`|~/ are allowed")
	_, err = zerobus.New("https://%", "")
	var urlErr *url.Error
	if !errors.Is(err, zerobus.ErrInvalidArgument) || !errors.As(err, &urlErr) || zerobus.Retryable(err) {
		t.Fatalf("invalid endpoint lost its typed cause: %v", err)
	}

	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "s"}), "https://example.com", "https://example.com")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})
	_, err = sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", nil, zerobus.WithJSON())
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: CreateStreamWithProvider: headers provider is required")
	_, err = sdk.CreateStreamWithProvider(ctxT(t), "", provider, zerobus.WithJSON())
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: CreateStreamWithProvider: table name is required")
	_, err = sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider)
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: CreateStreamWithProvider: WithProto requires a non-empty descriptor proto")
	_, err = sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"bad key": "v"}), zerobus.WithJSON(),
		zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
	if !errors.Is(err, zerobus.ErrInvalidArgument) || !strings.Contains(err.Error(), "header key") {
		t.Fatalf("bad header error = %v", err)
	}
}

func TestPublicUnaryErrorValues(t *testing.T) {
	client, sdk, _ := newUnary(t, &unaryServer{}, zerobus.WithUnaryMaxPayloadBytes(3))
	_, err := client.IngestRecord(ctxT(t), []byte(`{}`))
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "zerobus: IngestRecord: ingest payload too large: 4 bytes (the records joined into a JSON array) exceeds the configured limit of 3 bytes")
	var validation *zerobus.ValidationError
	if !errors.As(err, &validation) || validation.Kind != zerobus.ValidationPayloadTooLarge {
		t.Fatalf("missing typed validation cause: %v", err)
	}
	_, err = client.IngestRecord(ctxT(t), []byte(`x`))
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: IngestRecord: record 0 is not a single JSON object: it does not start with '{'")
	checkNotRetryable(t, err)
	_, err = sdk.NewUnaryClientWithProvider(" ", &countingProvider{}, zerobus.WithUnaryJSON())
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "zerobus: NewUnaryClientWithProvider: table name is required")
	other := newUnaryClient(t, sdk, &countingProvider{})
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = client.IngestRecord(ctxT(t), []byte(`{}`))
	// The size check precedes the closed check.
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "zerobus: IngestRecord: ingest payload too large: 4 bytes (the records joined into a JSON array) exceeds the configured limit of 3 bytes")
	_, err = other.IngestRecord(ctxT(t), []byte(`{}`))
	if !errors.Is(err, zerobus.ErrClosed) || zerobus.Retryable(err) || !strings.Contains(err.Error(), "SDK is closed") {
		t.Fatalf("closed unary ingest error = %v", err)
	}
	_, err = sdk.NewUnaryClientWithProvider("main.sales.orders", &countingProvider{}, zerobus.WithUnaryJSON())
	checkErrorValue(t, err, zerobus.ErrClosed, "zerobus: NewUnaryClientWithProvider: SDK is closed")
	checkNotRetryable(t, err)
}

func TestPublicOffsetExhaustedValue(t *testing.T) {
	// The core's logical-offset test reaches exhaustion by setting the counter.
	// A public stream cannot feasibly ingest 2^63 records in a test.
	if !errors.Is(stream.ErrOffsetExhausted, zerobus.ErrOffsetExhausted) {
		t.Fatal("offset exhaustion is not the exported value")
	}
}

func TestPublicServerStatusAndRetryableMethod(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{openErr: status.Error(codes.InvalidArgument, "bad stream")}), "https://example.com", "https://example.com")
	t.Cleanup(func() { _ = sdk.Close() })
	_, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	checkStatus(t, err, codes.InvalidArgument, "bad stream")
	if errors.Is(err, zerobus.ErrInvalidArgument) {
		t.Fatal("server InvalidArgument matched the local validation value")
	}
	var wrapped *zerobus.Error
	if !errors.As(err, &wrapped) || wrapped.Retryable() != zerobus.Retryable(err) {
		t.Fatalf("deprecated method differs from Retryable: %v", err)
	}

	client, _, _ := newUnary(t, &unaryServer{script: steps(codes.InvalidArgument)})
	_, err = client.IngestRecord(ctxT(t), []byte(`{}`))
	checkStatus(t, err, codes.InvalidArgument, "scripted InvalidArgument")
	if errors.Is(err, zerobus.ErrInvalidArgument) {
		t.Fatal("server InvalidArgument matched the local validation value")
	}
	client, _, _ = newUnary(t, &unaryServer{script: steps(codes.Unavailable)}, zerobus.WithUnaryRecovery(zerobus.RecoveryDisabled))
	_, err = client.IngestRecord(ctxT(t), []byte(`{}`))
	if !errors.As(err, &wrapped) || !wrapped.Retryable() || !zerobus.Retryable(err) {
		t.Fatalf("deprecated method did not preserve retryable classification: %v", err)
	}
}

func checkStatus(t *testing.T, err error, code codes.Code, message string) {
	t.Helper()
	st, ok := status.FromError(err)
	if !ok || st.Code() != code || status.Code(err) != code || !strings.Contains(st.Message(), message) || zerobus.Retryable(err) {
		t.Fatalf("status = %v, ok = %v, error = %v", st, ok, err)
	}
}
