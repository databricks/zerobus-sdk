package zerobus_test

import (
	"context"
	"errors"
	"net/url"
	"runtime"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func checkErrorValue(t *testing.T, err, target error, fragments ...string) {
	t.Helper()
	if !errors.Is(err, target) {
		t.Fatalf("error = %v, want %v", err, target)
	}
	for _, fragment := range fragments {
		if !strings.Contains(err.Error(), fragment) {
			t.Fatalf("error = %v, missing %q", err, fragment)
		}
	}
}

func checkNotRetryable(t *testing.T, err error) {
	t.Helper()
	if zerobus.Retryable(err) {
		t.Fatalf("error is retryable: %v", err)
	}
}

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
	checkErrorValue(t, err, zerobus.ErrStreamStillActive, "GetUnackedRecords", "active stream")
	_, err = st.IngestRecordsOffset([][]byte{[]byte(`{}`), []byte(`{}`)})
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "IngestRecordsOffset", "MaxBatchRecords=1")
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = st.IngestRecordOffset([]byte(`{}`))
	checkErrorValue(t, err, zerobus.ErrClosed, "IngestRecordOffset", "buffer closed")
	checkNotRetryable(t, err)
	err = st.WaitForOffset(0)
	checkErrorValue(t, err, zerobus.ErrClosed, "WaitForOffset", "offset was acknowledged")
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}), zerobus.WithJSON())
	checkErrorValue(t, err, zerobus.ErrClosed, "CreateStreamWithProvider", "SDK is closed")
	checkNotRetryable(t, err)
}

type invalidCase struct {
	name string
	run  func(*zerobus.SDK) error
	want error  // ErrInvalidArgument when nil
	text string // a part of the message, when set
}

var extraInvalidArgumentCases []invalidCase

func TestPublicInvalidArgumentValues(t *testing.T) {
	_, err := zerobus.New("https://%", "")
	var urlErr *url.Error
	if !errors.Is(err, zerobus.ErrInvalidArgument) || !errors.As(err, &urlErr) || zerobus.Retryable(err) {
		t.Fatalf("invalid endpoint lost its typed cause: %v", err)
	}

	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{streamID: "s"}), "https://example.com", "https://example.com")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})
	desc := mustMarshalDescriptor(t, &descriptorpb.DescriptorProto{
		Name:  proto.String("Record"),
		Field: []*descriptorpb.FieldDescriptorProto{descriptorField("id", 1, descriptorpb.FieldDescriptorProto_TYPE_INT64)},
	})
	protoStream, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider, zerobus.WithProto(desc))
	if err != nil {
		t.Fatal(err)
	}
	defer protoStream.Close()
	badDescriptorStream, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider, zerobus.WithProto([]byte{0xff}))
	if err != nil {
		t.Fatal(err)
	}
	defer badDescriptorStream.Close()
	client, _, _ := newUnary(t, &unaryServer{})
	headerError := func(headers map[string]string) error {
		_, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders",
			zerobus.NewStaticHeadersProvider(headers), zerobus.WithJSON(),
			zerobus.WithWaitForReady(), zerobus.WithCreateRetries(0))
		return err
	}
	cases := []invalidCase{
		{"empty endpoint", func(*zerobus.SDK) error { _, err := zerobus.New("", ""); return err }, nil, ""},
		{"invalid producer", func(*zerobus.SDK) error {
			_, err := zerobus.New("example.com", "", zerobus.WithProducerID("bad id"))
			return err
		}, nil, ""},
		{"stream provider", func(s *zerobus.SDK) error {
			_, err := s.CreateStreamWithProvider(ctxT(t), "main.sales.orders", nil, zerobus.WithJSON())
			return err
		}, nil, ""},
		{"stream table", func(s *zerobus.SDK) error {
			_, err := s.CreateStreamWithProvider(ctxT(t), "", provider, zerobus.WithJSON())
			return err
		}, nil, ""},
		{"stream descriptor", func(s *zerobus.SDK) error {
			_, err := s.CreateStreamWithProvider(ctxT(t), "main.sales.orders", provider)
			return err
		}, nil, ""},
		{"header key", func(*zerobus.SDK) error { return headerError(map[string]string{"bad key": "v"}) }, nil, ""},
		{name: "closed before ready", run: func(*zerobus.SDK) error { return closedBeforeReadyError(t) },
			want: zerobus.ErrClosed, text: "first open"},
		{"proto JSON single", func(*zerobus.SDK) error { _, err := protoStream.IngestJSONOffset([]byte(`{bad`)); return err }, nil, ""},
		{"proto JSON batch", func(*zerobus.SDK) error {
			_, err := protoStream.IngestJSONRecordsOffset([][]byte{[]byte(`{bad`)})
			return err
		}, nil, ""},
		{"proto JSON descriptor", func(*zerobus.SDK) error { _, err := badDescriptorStream.IngestJSONOffset([]byte(`{}`)); return err }, nil, ""},
		{"columns descriptor", func(*zerobus.SDK) error { _, err := zerobus.ColumnsFromDescriptor([]byte{0xff}); return err }, nil, ""},
		{"token credentials", func(*zerobus.SDK) error {
			_, err := zerobus.GetToken(ctxT(t), "https://example.com", "main.sales.orders", "", "secret", "ws")
			return err
		}, nil, ""},
		{"OAuth stream", func(s *zerobus.SDK) error {
			_, err := s.CreateStream(ctxT(t), "main.sales.orders", "", "secret", zerobus.WithJSON())
			return err
		}, nil, ""},
		{"OAuth unary", func(s *zerobus.SDK) error {
			_, err := s.NewUnaryClient("main.sales.orders", "", "secret", zerobus.WithUnaryJSON())
			return err
		}, nil, ""},
		{"recreate nil", func(s *zerobus.SDK) error { _, err := s.RecreateStream(ctxT(t), nil); return err }, nil, ""},
		{"UC table empty", func(s *zerobus.SDK) error {
			_, err := s.FetchProtoDescriptorFromUC(ctxT(t), "", "id", "secret")
			return err
		}, nil, ""},
		{"UC client ID", func(s *zerobus.SDK) error {
			_, err := s.FetchProtoDescriptorFromUC(ctxT(t), "main.sales.orders", "", "secret")
			return err
		}, nil, ""},
		{"UC client secret", func(s *zerobus.SDK) error {
			_, err := s.FetchProtoDescriptorFromUC(ctxT(t), "main.sales.orders", "id", "")
			return err
		}, nil, ""},
		{"UC table format", func(s *zerobus.SDK) error {
			_, err := s.FetchProtoDescriptorFromUC(ctxT(t), "bad", "id", "secret")
			return err
		}, nil, ""},
		{"UC config", func(*zerobus.SDK) error {
			s := zerobus.NewWithConn(nil, "https://example.com", "")
			defer s.Close()
			_, err := s.FetchProtoDescriptorFromUC(ctxT(t), "main.sales.orders", "id", "secret")
			return err
		}, nil, ""},
		{"unary provider", func(s *zerobus.SDK) error {
			_, err := s.NewUnaryClientWithProvider("main.sales.orders", nil, zerobus.WithUnaryJSON())
			return err
		}, nil, ""},
		{"unary table empty", func(s *zerobus.SDK) error {
			_, err := s.NewUnaryClientWithProvider("", provider, zerobus.WithUnaryJSON())
			return err
		}, nil, ""},
		{"unary table format", func(s *zerobus.SDK) error {
			_, err := s.NewUnaryClientWithProvider("bad", provider, zerobus.WithUnaryJSON())
			return err
		}, nil, ""},
		{"unary format", func(s *zerobus.SDK) error {
			_, err := s.NewUnaryClientWithProvider("main.sales.orders", provider)
			return err
		}, nil, ""},
		{"unary invalid JSON", func(*zerobus.SDK) error { _, err := client.IngestRecord(ctxT(t), []byte(`x`)); return err }, nil, ""},
		{"unary invalid UTF-8", func(*zerobus.SDK) error { _, err := client.IngestRecord(ctxT(t), []byte{0xff}); return err }, nil, ""},
		{"header value", func(*zerobus.SDK) error { return headerError(map[string]string{"x-value": "bad\nvalue"}) }, nil, ""},
		{"header duplicate", func(*zerobus.SDK) error { return headerError(map[string]string{"x-key": "a", "X-Key": "b"}) }, nil, ""},
	}
	cases = append(cases, extraInvalidArgumentCases...)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.run(sdk)
			want := tc.want
			if want == nil {
				want = zerobus.ErrInvalidArgument
			}
			if !errors.Is(err, want) {
				t.Fatalf("error = %v, want %v", err, want)
			}
			if !strings.Contains(err.Error(), tc.text) {
				t.Fatalf("error = %v, want text %q", err, tc.text)
			}
			for _, other := range []error{zerobus.ErrInvalidArgument, zerobus.ErrClosed, zerobus.ErrPayloadTooLarge, zerobus.ErrStreamStillActive, zerobus.ErrOffsetExhausted} {
				if other != want && errors.Is(err, other) {
					t.Fatalf("error = %v, also matched %v", err, other)
				}
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := protoStream.IngestJSONRecordsOffsetContext(ctx, [][]byte{[]byte(`{}`)}); !errors.Is(err, context.Canceled) || errors.Is(err, zerobus.ErrInvalidArgument) {
		t.Fatalf("canceled JSON conversion = %v", err)
	}
	if _, err := zerobus.GetToken(ctx, "https://example.com", "main.sales.orders", "id", "secret", "ws"); !errors.Is(err, context.Canceled) || errors.Is(err, zerobus.ErrInvalidArgument) {
		t.Fatalf("canceled token request = %v", err)
	}
}

func closedBeforeReadyError(t *testing.T) error {
	t.Helper()
	creates := make(chan *zerobuspb.CreateIngestStreamRequest, 1)
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{noReady: true, creates: creates}), "https://example.com", "https://example.com")
	defer sdk.Close()
	result := make(chan error, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go func() {
		_, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders",
			zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
			zerobus.WithJSON(), zerobus.WithWaitForReady())
		result <- err
	}()
	select {
	case <-creates:
	case <-ctx.Done():
		return ctx.Err()
	}
	if err := sdk.Close(); err != nil {
		return err
	}
	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func TestFailedStreamIngestMatchesClosed(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{openErr: status.Error(codes.Unavailable, "server unavailable")}), "https://example.com", "https://example.com")
	defer sdk.Close()
	st, err := sdk.CreateStreamWithProvider(ctxT(t), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
		zerobus.WithJSON(), zerobus.WithCreateRetries(0))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := st.WaitForOffsetContext(ctx, 0); status.Code(err) != codes.Unavailable || !zerobus.Retryable(err) {
		t.Fatalf("terminal error = %v", err)
	}
	for !st.IsClosed() {
		if ctx.Err() != nil {
			t.Fatal("stream did not close")
		}
		runtime.Gosched()
	}
	for _, ingest := range []func() error{
		func() error { _, err := st.IngestRecordOffset([]byte(`{}`)); return err },
		func() error { _, err := st.IngestRecordsOffset([][]byte{[]byte(`{}`)}); return err },
	} {
		err := ingest()
		if !errors.Is(err, zerobus.ErrClosed) || status.Code(err) != codes.Unavailable || !zerobus.Retryable(err) {
			t.Fatalf("failed stream ingest = %v", err)
		}
	}
}

func TestPublicUnaryErrorValues(t *testing.T) {
	client, sdk, _ := newUnary(t, &unaryServer{}, zerobus.WithUnaryMaxPayloadBytes(3))
	_, err := client.IngestRecord(ctxT(t), []byte(`{}`))
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "IngestRecord", "configured limit")
	var validation *zerobus.ValidationError
	if !errors.As(err, &validation) || validation.Kind != zerobus.ValidationPayloadTooLarge {
		t.Fatalf("missing typed validation cause: %v", err)
	}
	_, err = client.IngestRecord(ctxT(t), []byte(`x`))
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "IngestRecord", "not a single JSON object")
	checkNotRetryable(t, err)
	_, err = sdk.NewUnaryClientWithProvider(" ", &countingProvider{}, zerobus.WithUnaryJSON())
	checkErrorValue(t, err, zerobus.ErrInvalidArgument, "NewUnaryClientWithProvider", "table name")
	other := newUnaryClient(t, sdk, &countingProvider{})
	if err := sdk.Close(); err != nil {
		t.Fatal(err)
	}
	_, err = client.IngestRecord(ctxT(t), []byte(`{}`))
	// The size check precedes the closed check.
	checkErrorValue(t, err, zerobus.ErrPayloadTooLarge, "IngestRecord", "configured limit")
	_, err = other.IngestRecord(ctxT(t), []byte(`{}`))
	if !errors.Is(err, zerobus.ErrClosed) || zerobus.Retryable(err) || !strings.Contains(err.Error(), "SDK is closed") {
		t.Fatalf("closed unary ingest error = %v", err)
	}
	_, err = sdk.NewUnaryClientWithProvider("main.sales.orders", &countingProvider{}, zerobus.WithUnaryJSON())
	checkErrorValue(t, err, zerobus.ErrClosed, "NewUnaryClientWithProvider", "SDK is closed")
	checkNotRetryable(t, err)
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
