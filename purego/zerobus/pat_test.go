//go:build zerobus_pat

package zerobus_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

const testPAT = "dapi-test-token"

// The personal access token entry point shares the table name check.
func TestCreateStreamWithPersonalAccessTokenRejectsInvalidTableBeforeDialing(t *testing.T) {
	var dials atomic.Int64
	dial := func() (*transport.Conn, error) {
		dials.Add(1)
		return nil, errors.New("dial must not be reached")
	}
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	if err != nil {
		t.Fatalf("NewWithDial: %v", err)
	}
	defer sdk.Close()

	st, err := sdk.CreateStreamWithPersonalAccessToken(context.Background(), "orders", testPAT, zerobus.WithJSON())
	if err == nil {
		_ = st.Close()
		t.Fatal("CreateStreamWithPersonalAccessToken succeeded, want a validation error")
	}
	const want = `table name must be catalog.schema.table, got "orders"`
	if zerobus.Retryable(err) || !strings.Contains(err.Error(), want) {
		t.Errorf("error = %v, want a permanent %q", err, want)
	}
	if n := dials.Load(); n != 0 {
		t.Errorf("SDK dialed %d times, want 0", n)
	}
}

func TestCreateStreamWithPersonalAccessTokenRejectsInvalidTokenBeforeDialing(t *testing.T) {
	var dials atomic.Int64
	dial := func() (*transport.Conn, error) {
		dials.Add(1)
		return nil, errors.New("dial must not be reached")
	}
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	if err != nil {
		t.Fatalf("NewWithDial: %v", err)
	}
	defer sdk.Close()

	tests := []struct {
		name  string
		token string
	}{
		{name: "empty", token: ""},
		{name: "spaces", token: "   "},
		{name: "whitespace", token: "\t\r\n"},
		{name: "control character", token: testPAT + "\n" + testPAT},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := sdk.CreateStreamWithPersonalAccessToken(context.Background(),
				"main.sales.orders", tc.token, zerobus.WithJSON(), zerobus.WithWaitForReady())
			if err == nil {
				_ = st.Close()
				t.Fatal("CreateStreamWithPersonalAccessToken succeeded, want an invalid-token error")
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
			var zerr *zerobus.Error
			if !errors.As(err, &zerr) || zerr.Op != "CreateStreamWithPersonalAccessToken" {
				t.Errorf("error %v is not an *Error for CreateStreamWithPersonalAccessToken", err)
			}
			if strings.Contains(err.Error(), testPAT) {
				t.Errorf("error %q echoes the token", err)
			}
		})
	}
	if got := dials.Load(); got != 0 {
		t.Errorf("dialed %d time(s), want invalid tokens rejected before dialing", got)
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Errorf("SDK tracks %d streams, want 0 after rejected creates", n)
	}
}

func TestCreateStreamWithPersonalAccessTokenSendsBearerToken(t *testing.T) {
	srv := &echoServer{streamID: "stream-pat", authorizations: make(chan []string, 1)}
	conn := dialEcho(t, srv)
	// No workspace URL: PAT authentication does not use it.
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "")
	defer sdk.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateStreamWithPersonalAccessToken(ctx, "main.sales.orders", testPAT,
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		t.Fatalf("CreateStreamWithPersonalAccessToken: %v", err)
	}
	defer st.Close()

	if got := <-srv.authorizations; len(got) != 1 || got[0] != "Bearer "+testPAT {
		t.Fatalf("server saw authorization %q, want exactly [%q]", got, "Bearer "+testPAT)
	}
	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("IngestRecordOffset: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

func TestNewAndStreamsAcceptHostWithoutWorkspaceID(t *testing.T) {
	endpoint := "https://single-label"
	tests := []struct {
		name   string
		create func(context.Context, *zerobus.SDK) (*zerobus.Stream, error)
	}{
		{
			name: "personal access token",
			create: func(ctx context.Context, sdk *zerobus.SDK) (*zerobus.Stream, error) {
				return sdk.CreateStreamWithPersonalAccessToken(ctx, "main.sales.orders", testPAT,
					zerobus.WithJSON(), zerobus.WithWaitForReady())
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			clearProxyEnvironment(t)
			sdk, err := zerobus.New(endpoint, "")
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			if err := sdk.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			conn := dialEcho(t, &echoServer{streamID: tc.name})
			sdk = zerobus.NewWithConn(conn, endpoint, "")
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			st, err := tc.create(ctx, sdk)
			if err != nil {
				t.Fatalf("create stream: %v", err)
			}
			defer st.Close()
		})
	}
}

// A rejected PAT fails stream creation on the first attempt, because retrying
// cannot change the token.
func TestCreateStreamWithPersonalAccessTokenAuthRejectionIsNotRetried(t *testing.T) {
	testCreateStreamAuthRejection(t, 1, testPAT,
		func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
			return sdk.CreateStreamWithPersonalAccessToken(ctx, "main.sales.orders", testPAT, opts...)
		})
}

// Both PAT creation paths keep auth rejections terminal even with a positive
// first-open budget, whether recovery is enabled or disabled.
func TestCreateRetriesPersonalAccessTokenAuthRejection(t *testing.T) {
	provider, err := zerobus.NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatal(err)
	}
	paths := []struct {
		name   string
		create func(context.Context, *zerobus.SDK, ...zerobus.StreamOption) (*zerobus.Stream, error)
	}{
		{"direct", func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
			return sdk.CreateStreamWithPersonalAccessToken(ctx, "main.sales.orders", testPAT, opts...)
		}},
		{"provider", func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
			return sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, opts...)
		}},
	}
	settings := []struct {
		name string
		opts []zerobus.StreamOption
	}{
		{"unset", nil},
		{"zero", []zerobus.StreamOption{zerobus.WithCreateRetries(0)}},
		{"positive", []zerobus.StreamOption{zerobus.WithCreateRetries(3)}},
		{"positive without recovery", []zerobus.StreamOption{zerobus.WithRecovery(zerobus.RecoveryDisabled), zerobus.WithCreateRetries(3)}},
	}
	for _, path := range paths {
		for _, setting := range settings {
			t.Run(path.name+"/"+setting.name, func(t *testing.T) {
				testCreateStreamAuthRejection(t, 1, testPAT,
					func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
						return path.create(ctx, sdk, append(opts, setting.opts...)...)
					})
			})
		}
	}
}

// PAT streams still retry transient first-open errors under the create budget,
// even when recovery is disabled, through both public creation paths.
func TestCreateRetriesPersonalAccessTokenTransientFailure(t *testing.T) {
	provider, err := zerobus.NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"direct", "provider"} {
		t.Run(path, func(t *testing.T) {
			srv := &echoServer{openErr: status.Error(codes.Unavailable, "try again")}
			conn := dialEcho(t, srv)
			sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "")
			defer sdk.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			opts := []zerobus.StreamOption{
				zerobus.WithJSON(), zerobus.WithWaitForReady(),
				zerobus.WithRecovery(zerobus.RecoveryDisabled),
				zerobus.WithCreateRetries(2), zerobus.WithRecoveryBackoff(time.Millisecond),
			}
			var st *zerobus.Stream
			var err error
			if path == "direct" {
				st, err = sdk.CreateStreamWithPersonalAccessToken(ctx, "main.sales.orders", testPAT, opts...)
			} else {
				st, err = sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, opts...)
			}
			if err == nil {
				_ = st.Close()
				t.Fatal("stream creation succeeded, want transient open failure")
			}
			if !zerobus.Retryable(err) || status.Code(err) != codes.Unavailable {
				t.Fatalf("error = %v, want retryable Unavailable", err)
			}
			if got := srv.createCount.Load(); got != 3 {
				t.Fatalf("open attempts = %d, want 3", got)
			}
		})
	}
}

func TestNewPersonalAccessTokenHeadersProvider(t *testing.T) {
	if p, err := zerobus.NewPersonalAccessTokenHeadersProvider("  "); err == nil || p != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider(blank) = (%v, %v), want (nil, error)", p, err)
	} else if zerobus.Retryable(err) {
		t.Errorf("error %v is retryable, want permanent", err)
	}

	provider, err := zerobus.NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		if out := fmt.Sprintf(verb, provider); strings.Contains(out, testPAT) {
			t.Errorf("fmt.Sprintf(%q, provider) = %q, leaks the token", verb, out)
		}
	}

	srv := &echoServer{streamID: "stream-pat-provider", authorizations: make(chan []string, 1)}
	conn := dialEcho(t, srv)
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer st.Close()
	if got := <-srv.authorizations; len(got) != 1 || got[0] != "Bearer "+testPAT {
		t.Fatalf("server saw authorization %q, want exactly [%q]", got, "Bearer "+testPAT)
	}
}
