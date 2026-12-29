package zerobus_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCreateStreamDefaultReportsOpenErrors(t *testing.T) {
	for _, tc := range []struct {
		name string
		code codes.Code
		want string
	}{
		{"auth rejection", codes.PermissionDenied, `zerobus: CreateStreamWithAuth: stream: open: transport: open "main.sales.orders": await ready response: transport: recv on stream ephemeral-stream: rpc error: code = PermissionDenied desc = rejected`},
		{"missing table", codes.NotFound, `zerobus: CreateStreamWithAuth: stream: open: transport: open "main.sales.orders": await ready response: transport: recv on stream ephemeral-stream: rpc error: code = NotFound desc = rejected`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := &echoServer{openErr: status.Error(tc.code, "rejected")}
			sdk := zerobus.NewWithConn(dialEcho(t, srv), "https://example.com", "https://example.com")
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})
			st, err := sdk.CreateStreamWithAuth(ctx, "main.sales.orders", zerobus.Headers(provider),
				zerobus.WithJSON(), zerobus.WithRecoveryBackoff(time.Millisecond))
			if st != nil {
				defer st.Close()
			}
			if st != nil || err == nil || zerobus.Retryable(err) {
				t.Fatalf("CreateStreamWithAuth = (%v, %v), want non-retryable error", st, err)
			}
			if err.Error() != tc.want {
				t.Errorf("error = %q, want %q", err, tc.want)
			}
			if status.Code(err) != tc.code {
				t.Errorf("status code = %v, want %v", status.Code(err), tc.code)
			}
		})
	}
}

func TestCreateStreamOpenMode(t *testing.T) {
	for _, tc := range []struct {
		name string
		opts []zerobus.StreamOption
		wait bool
	}{
		{"default", nil, true},
		{"async", []zerobus.StreamOption{zerobus.WithAsyncOpen()}, false},
		{"async then wait", []zerobus.StreamOption{zerobus.WithAsyncOpen(), zerobus.WithWaitForReady()}, true},
		{"wait then async", []zerobus.StreamOption{zerobus.WithWaitForReady(), zerobus.WithAsyncOpen()}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{noReady: true}), "https://example.com", "https://example.com")
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			opts := append([]zerobus.StreamOption{zerobus.WithJSON()}, tc.opts...)
			st, err := sdk.CreateStreamWithAuth(ctx, "main.sales.orders",
				zerobus.Headers(zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})), opts...)
			if tc.wait {
				if st != nil {
					defer st.Close()
				}
				if st != nil || !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("create = (%v, %v), want deadline error", st, err)
				}
				return
			}
			// The server never sends the ready response, so a create that waited
			// would return the deadline error.
			if err != nil {
				t.Fatalf("async create: %v", err)
			}
			defer st.Close()
		})
	}
}

// A static headers provider with no headers can never open a stream. Creation
// must return that error, not retry it until the context deadline.
func TestCreateStreamReportsEmptyStaticHeaders(t *testing.T) {
	sdk := zerobus.NewWithConn(dialEcho(t, &echoServer{}), "https://example.com", "https://example.com")
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := sdk.CreateStreamWithAuth(ctx, "main.sales.orders",
		zerobus.Headers(zerobus.NewStaticHeadersProvider(nil)), zerobus.WithJSON())
	if st != nil {
		defer st.Close()
	}
	if st != nil || err == nil || zerobus.Retryable(err) {
		t.Fatalf("CreateStreamWithAuth = (%v, %v), want non-retryable error", st, err)
	}
	if !strings.Contains(err.Error(), "auth: static headers are empty") {
		t.Errorf("error = %q, want the empty static headers error", err)
	}
}
