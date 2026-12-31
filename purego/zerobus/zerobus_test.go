package zerobus_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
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

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/types/descriptorpb"
	"google.golang.org/protobuf/types/dynamicpb"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func TestGRPCTarget(t *testing.T) {
	tests := []struct {
		name      string
		endpoint  string
		want      string
		wantErr   bool
		wantError string
	}{
		{name: "https URL", endpoint: "https://ws.zerobus.databricks.com", want: "ws.zerobus.databricks.com:443"},
		{name: "https URL with port", endpoint: "https://ws.zerobus.databricks.com:8443", want: "ws.zerobus.databricks.com:8443"},
		{name: "http URL rejected", endpoint: "http://localhost:8080", wantErr: true, wantError: "zerobusEndpoint must use an https:// URL or dns:/// target"},
		{name: "bare host", endpoint: "ws.zerobus.databricks.com", want: "ws.zerobus.databricks.com:443"},
		{name: "host:port", endpoint: "ws.zerobus.databricks.com:9000", want: "ws.zerobus.databricks.com:9000"},
		{name: "IPv6 URL", endpoint: "https://[::1]", want: "[::1]:443"},
		{name: "IPv6 URL with port", endpoint: "https://[::1]:8443", want: "[::1]:8443"},
		{name: "bare IPv6", endpoint: "::1", want: "[::1]:443"},
		{name: "bracketed IPv6 with port", endpoint: "[::1]:8443", want: "[::1]:8443"},
		{name: "scoped IPv6 URL", endpoint: "https://[fe80::1%25eth0]:8443", want: "[fe80::1%25eth0]:8443"},
		{name: "scoped IPv6 dns target", endpoint: "dns:///[fe80::1%25eth0]:443", want: "dns:///[fe80::1%25eth0]:443"},
		{name: "resolver target passthrough", endpoint: "passthrough:///bufnet", wantErr: true, wantError: "zerobusEndpoint must use an https:// URL or dns:/// target"},
		{name: "dns authority rejected", endpoint: "dns://authority/workspace.example.com", wantErr: true, wantError: "zerobusEndpoint must use an https:// URL or dns:/// target"},
		{name: "unix resolver rejected", endpoint: "unix:///tmp/zerobus.sock", wantErr: true, wantError: "zerobusEndpoint must use an https:// URL or dns:/// target"},
		{name: "unix URI rejected", endpoint: "unix:/tmp/zerobus.sock", wantErr: true, wantError: "zerobusEndpoint must use an https:// URL or dns:/// target"},
		{name: "dns target", endpoint: "dns:///ws.zerobus.databricks.com:443", want: "dns:///ws.zerobus.databricks.com:443"},
		{name: "trims whitespace", endpoint: "  https://ws.databricks.com  ", want: "ws.databricks.com:443"},
		{name: "port 0 rejected", endpoint: "ws.zerobus.databricks.com:0", wantErr: true, wantError: "zerobusEndpoint port must be between 1 and 65535"},
		{name: "port 65536 rejected", endpoint: "https://ws.zerobus.databricks.com:65536", wantErr: true, wantError: "zerobusEndpoint port must be between 1 and 65535"},
		{name: "two ports rejected", endpoint: "https://ws.zerobus.databricks.com:1:443", wantErr: true, wantError: "zerobusEndpoint must have one host and at most one port"},
		{name: "stray bracket rejected", endpoint: "https://ws.zerobus.databricks.com:1]:443", wantErr: true, wantError: "zerobusEndpoint must have one host and at most one port"},
		{name: "stray close bracket rejected", endpoint: "https://ws.zerobus.databricks.com]:443", wantErr: true, wantError: "zerobusEndpoint must have one host and at most one port"},
		// Go 1.25 url.Parse accepts a stray '['; later versions reject it first.
		{name: "stray open bracket rejected", endpoint: "https://ws.zero[bus.databricks.com:443", wantErr: true},
		{name: "port 1 accepted", endpoint: "ws.zerobus.databricks.com:1", want: "ws.zerobus.databricks.com:1"},
		{name: "port 65535 accepted", endpoint: "https://ws.zerobus.databricks.com:65535", want: "ws.zerobus.databricks.com:65535"},
		{name: "empty", endpoint: "", wantErr: true},
		{name: "empty host", endpoint: "https://", wantErr: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := zerobus.GRPCTarget(tc.endpoint)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("GRPCTarget(%q) = %q, want error", tc.endpoint, got)
				}
				if tc.wantError != "" && err.Error() != tc.wantError {
					t.Errorf("GRPCTarget(%q) error = %q, want %q", tc.endpoint, err, tc.wantError)
				}
				return
			}
			if err != nil {
				t.Fatalf("GRPCTarget(%q): %v", tc.endpoint, err)
			}
			if got != tc.want {
				t.Errorf("GRPCTarget(%q) = %q, want %q", tc.endpoint, got, tc.want)
			}
		})
	}
}

func TestNewAcceptsEndpointForms(t *testing.T) {
	tests := []struct {
		name     string
		endpoint string
	}{
		{name: "dns resolver target", endpoint: "dns:///workspace.example.com:443"},
		{name: "bare host", endpoint: "workspace.example.com"},
		{name: "host and port", endpoint: "workspace.example.com:9000"},
		{name: "uppercase HTTPS scheme", endpoint: "HTTPS://workspace.example.com"},
		{name: "scoped IPv6 URL", endpoint: "https://[fe80::1%25eth0]:443"},
		{name: "scoped IPv6 dns target", endpoint: "dns:///[fe80::1%25eth0]:443"},
	}
	for _, tc := range tests {
		// A shared connection builds the gRPC client in New, so New also
		// checks that grpc-go accepts the target.
		for _, perStream := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/per stream %v", tc.name, perStream), func(t *testing.T) {
				clearProxyEnvironment(t)
				sdk, err := zerobus.New(tc.endpoint, "https://workspace.example.com",
					zerobus.WithConnectionPerStream(perStream))
				if err != nil {
					t.Fatalf("New: %v", err)
				}
				if err := sdk.Close(); err != nil {
					t.Errorf("Close: %v", err)
				}
			})
		}
	}
}

func TestOAuthRequiresWorkspaceIDAtStreamCreation(t *testing.T) {
	clearProxyEnvironment(t)

	endpoint := "https://single-label"
	sdk, err := zerobus.New(endpoint, "https://workspace.example.com")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer sdk.Close()

	_, err = sdk.CreateStream(
		context.Background(), "main.sales.orders", "id", "secret", zerobus.WithJSON())
	if err == nil {
		t.Fatal("CreateStream succeeded, want a missing workspace ID error")
	}
	want := "zerobus: CreateStream: auth: oauth: " +
		`zerobusEndpoint host "single-label" has no workspace subdomain`
	if got := err.Error(); got != want {
		t.Errorf("CreateStream error = %q, want %q", got, want)
	}
	if zerobus.Retryable(err) {
		t.Errorf("error %v is retryable, want permanent", err)
	}
}

func TestCustomHeadersAcceptHostWithoutWorkspaceID(t *testing.T) {
	clearProxyEnvironment(t)
	endpoint := "https://single-label"
	sdk, err := zerobus.New(endpoint, "")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := sdk.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	conn := dialEcho(t, &echoServer{streamID: "custom-headers"})
	sdk = zerobus.NewWithConn(conn, endpoint, "")
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{
		"authorization": "Bearer test-token",
	})
	stream, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Errorf("Stream.Close: %v", err)
	}
}

func clearProxyEnvironment(t *testing.T) {
	t.Helper()
	for _, name := range []string{
		"grpc_proxy", "GRPC_PROXY", "https_proxy", "HTTPS_PROXY",
		"http_proxy", "HTTP_PROXY", "no_grpc_proxy", "NO_GRPC_PROXY",
		"no_proxy", "NO_PROXY",
	} {
		t.Setenv(name, "")
	}
}

func TestNewRejectsMalformedEndpoints(t *testing.T) {
	tests := []struct {
		name         string
		endpoint     string
		workspaceURL string
		wantError    string
	}{
		{
			name:         "empty Zerobus host",
			endpoint:     "https://",
			workspaceURL: "https://workspace.example.com",
			wantError:    `zerobus: New: zerobusEndpoint has no host: "https://"`,
		},
		{
			name:         "unsupported resolver scheme",
			endpoint:     "passthrough:///workspace.example.com",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must use an https:// URL or dns:/// target",
		},
		{
			name:         "dns resolver authority",
			endpoint:     "dns://authority/workspace.example.com",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must use an https:// URL or dns:/// target",
		},
		{
			name:         "unix resolver target",
			endpoint:     "unix:/tmp/zerobus.sock",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must use an https:// URL or dns:/// target",
		},
		{
			name:         "Zerobus port 0",
			endpoint:     "https://workspace.example.com:0",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint port must be between 1 and 65535",
		},
		{
			name:         "workspace port 65536",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com:65536",
			wantError:    `zerobus: New: ucEndpoint port must be between 1 and 65535: "https://workspace.example.com:65536"`,
		},
		{
			name:         "workspace with two ports",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com:1:443",
			wantError:    `zerobus: New: ucEndpoint must have one host and at most one port: "https://workspace.example.com:1:443"`,
		},
		{
			name:         "workspace with a stray bracket",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com:1]:443",
			wantError:    `zerobus: New: ucEndpoint must have one host and at most one port: "https://workspace.example.com:1]:443"`,
		},
		{
			name:         "workspace with a stray close bracket",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com]:443",
			wantError:    `zerobus: New: ucEndpoint must have one host and at most one port: "https://workspace.example.com]:443"`,
		},
		{
			name:         "empty workspace host",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://",
			wantError:    `zerobus: New: ucEndpoint has no host: "https://"`,
		},
		{
			name:         "workspace query",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com?x=1",
			wantError:    `zerobus: New: ucEndpoint must not contain a query string: "https://workspace.example.com?x=1"`,
		},
		{
			name:         "Zerobus path",
			endpoint:     "https://workspace.example.com/path",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must contain only a host and port",
		},
		{
			name:         "Zerobus query",
			endpoint:     "https://workspace.example.com?x=1",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must contain only a host and port",
		},
		{
			name:         "Zerobus fragment",
			endpoint:     "https://workspace.example.com#part",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must contain only a host and port",
		},
		{
			name:         "Zerobus userinfo",
			endpoint:     "https://user@workspace.example.com",
			workspaceURL: "https://workspace.example.com",
			wantError:    "zerobus: New: zerobusEndpoint must contain only a host and port",
		},
		{
			name:         "workspace fragment",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://workspace.example.com#part",
			wantError:    `zerobus: New: ucEndpoint must not contain a fragment: "https://workspace.example.com#part"`,
		},
		{
			name:         "workspace userinfo",
			endpoint:     "https://workspace.example.com",
			workspaceURL: "https://user@workspace.example.com",
			wantError:    `zerobus: New: ucEndpoint must not contain userinfo: "https://user@workspace.example.com"`,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := zerobus.New(tc.endpoint, tc.workspaceURL)
			if err == nil {
				t.Fatal("New succeeded, want a configuration error")
			}
			if got := err.Error(); got != tc.wantError {
				t.Errorf("New error = %q, want %q", got, tc.wantError)
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
		})
	}
}

func TestNewRejectsInvalidProxyConfiguration(t *testing.T) {
	t.Run("unsupported scheme", func(t *testing.T) {
		clearProxyEnvironment(t)
		t.Setenv("grpc_proxy", "socks5://proxy.example:1080")

		_, err := zerobus.New(
			"https://workspace.example.com",
			"https://workspace.example.com",
		)
		if err == nil {
			t.Fatal("New succeeded, want invalid proxy URL error")
		}
		if got, want := err.Error(), "zerobus: New: proxy URL in grpc_proxy must use http or https and have a host"; got != want {
			t.Errorf("New error = %q, want %q", got, want)
		}
		if zerobus.Retryable(err) {
			t.Errorf("error %v is retryable, want permanent", err)
		}
	})

	for _, value := range []string{"https://", "http://"} {
		t.Run("empty host "+value, func(t *testing.T) {
			clearProxyEnvironment(t)
			t.Setenv("grpc_proxy", value)

			_, err := zerobus.New(
				"https://workspace.example.com",
				"https://workspace.example.com",
			)
			if err == nil {
				t.Fatal("New succeeded, want invalid proxy URL error")
			}
			if got, want := err.Error(), "zerobus: New: proxy URL in grpc_proxy must use http or https and have a host"; got != want {
				t.Errorf("New error = %q, want %q", got, want)
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
		})
	}
}

func TestNewRejectsInvalidWorkspaceProxyConfiguration(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("HTTPS_PROXY", "socks5://proxy.example:1080")
	t.Setenv("NO_PROXY", "zerobus.example.com")

	_, err := zerobus.New(
		"https://zerobus.example.com",
		"https://workspace.example.com",
	)
	if err == nil {
		t.Fatal("New succeeded, want invalid workspace proxy URL error")
	}
	if got, want := err.Error(), "zerobus: New: proxy URL in HTTPS_PROXY must use http or https and have a host"; got != want {
		t.Errorf("New error = %q, want %q", got, want)
	}
	if zerobus.Retryable(err) {
		t.Errorf("error %v is retryable, want permanent", err)
	}
}

type replacedTransport struct{}

func (replacedTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return nil, errors.New("replaced transport")
}

// An application can replace http.DefaultTransport with a RoundTripper that is
// not an *http.Transport. The SDK then uses it with its own proxy settings, so
// New must not check the workspace proxy.
func TestNewSkipsWorkspaceProxyCheckForReplacedTransport(t *testing.T) {
	clearProxyEnvironment(t)
	t.Setenv("HTTPS_PROXY", "socks5://proxy.example:1080")
	zerobus.SetDefaultHTTPClient(t, func(timeout time.Duration) *http.Client {
		return &http.Client{Transport: replacedTransport{}, Timeout: timeout}
	})

	// The loopback Zerobus host connects directly, so only the workspace
	// host would select the socks5 proxy.
	sdk, err := zerobus.New("https://127.0.0.1:8443", "https://workspace.example.com")
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if err := sdk.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
}

func TestResolveStreamConfigDefaults(t *testing.T) {
	rt, desc, maxInflight, recovery, waitReady := zerobus.ResolveStreamConfig()
	if rt != int32(zerobuspb.RecordType_PROTO) {
		t.Errorf("default record type = %d, want PROTO(%d)", rt, zerobuspb.RecordType_PROTO)
	}
	if desc != nil {
		t.Errorf("default descriptor = %v, want nil", desc)
	}
	if maxInflight != stream_DefaultMaxInflight {
		t.Errorf("default MaxInflight = %d, want %d", maxInflight, stream_DefaultMaxInflight)
	}
	if recovery != zerobus.RecoveryEnabled {
		t.Errorf("default recovery = %v, want RecoveryEnabled", recovery)
	}
	if waitReady {
		t.Error("default waitReady = true, want false")
	}
}

// stream_DefaultMaxInflight mirrors internal/stream.DefaultMaxInflight so the
// test asserts the wired-through default without importing the internal const.
const stream_DefaultMaxInflight = 1_000_000

func TestResolveStreamConfigOptions(t *testing.T) {
	desc := []byte("descriptor-bytes")
	rt, gotDesc, maxInflight, recovery, waitReady := zerobus.ResolveStreamConfig(
		zerobus.WithProto(desc),
		zerobus.WithMaxInflight(42),
		zerobus.WithRecovery(zerobus.RecoveryDisabled),
		zerobus.WithWaitForReady(),
	)
	if rt != int32(zerobuspb.RecordType_PROTO) {
		t.Errorf("record type = %d, want PROTO(%d)", rt, zerobuspb.RecordType_PROTO)
	}
	if string(gotDesc) != string(desc) {
		t.Errorf("descriptor = %q, want %q", gotDesc, desc)
	}
	if maxInflight != 42 {
		t.Errorf("MaxInflight = %d, want 42", maxInflight)
	}
	if recovery != zerobus.RecoveryDisabled {
		t.Errorf("recovery = %v, want RecoveryDisabled", recovery)
	}
	if !waitReady {
		t.Error("waitReady = false, want true")
	}
}

func TestWithJSONClearsDescriptor(t *testing.T) {
	// WithProto then WithJSON must drop the descriptor: a JSON stream carries none.
	rt, desc, _, _, _ := zerobus.ResolveStreamConfig(zerobus.WithProto([]byte("d")), zerobus.WithJSON())
	if rt != int32(zerobuspb.RecordType_JSON) {
		t.Errorf("record type = %d, want JSON", rt)
	}
	if desc != nil {
		t.Errorf("descriptor = %q, want nil after WithJSON", desc)
	}
}

func TestResolveStreamTuningOptions(t *testing.T) {
	pauseWait := 3 * time.Second
	recoveryTimeout, recoveryBackoff, lackOfAckTimeout, maxBatchRecords, gotPauseWait :=
		zerobus.ResolveStreamTuning(
			zerobus.WithRecoveryTimeout(11*time.Second),
			zerobus.WithRecoveryBackoff(12*time.Second),
			zerobus.WithLackOfAckTimeout(13*time.Second),
			zerobus.WithMaxBatchRecords(14),
			zerobus.WithStreamPausedMaxWait(pauseWait),
		)
	if recoveryTimeout != 11*time.Second {
		t.Errorf("RecoveryTimeout = %v, want 11s", recoveryTimeout)
	}
	if recoveryBackoff != 12*time.Second {
		t.Errorf("RecoveryBackoff = %v, want 12s", recoveryBackoff)
	}
	if lackOfAckTimeout != 13*time.Second {
		t.Errorf("LackOfAckTimeout = %v, want 13s", lackOfAckTimeout)
	}
	if maxBatchRecords != 14 {
		t.Errorf("MaxBatchRecords = %d, want 14", maxBatchRecords)
	}
	if gotPauseWait == nil || *gotPauseWait != pauseWait {
		t.Errorf("StreamPausedMaxWait = %v, want %v", gotPauseWait, pauseWait)
	}

	_, _, _, _, zeroPauseWait := zerobus.ResolveStreamTuning(zerobus.WithStreamPausedMaxWait(0))
	if zeroPauseWait == nil || *zeroPauseWait != 0 {
		t.Errorf("explicit zero StreamPausedMaxWait = %v, want pointer to zero", zeroPauseWait)
	}
}

func TestWithCreateRetriesOption(t *testing.T) {
	if got := zerobus.ResolveCreateRetries(); got != nil {
		t.Errorf("default CreateRetries = %d, want unset", *got)
	}
	if got := zerobus.ResolveCreateRetries(zerobus.WithCreateRetries(0)); got == nil || *got != 0 {
		t.Errorf("WithCreateRetries(0) = %v, want explicit 0", got)
	}
	if got := zerobus.ResolveCreateRetries(zerobus.WithCreateRetries(3)); got == nil || *got != 3 {
		t.Errorf("WithCreateRetries(3) = %v, want 3", got)
	}
	if got := zerobus.ResolveCreateRetries(zerobus.WithCreateRetries(-1)); got != nil {
		t.Errorf("WithCreateRetries(-1) = %d, want unset", *got)
	}
	if got := zerobus.ResolveCreateRetries(zerobus.WithCreateRetries(3), zerobus.WithCreateRetries(-1)); got != nil {
		t.Errorf("WithCreateRetries(3), WithCreateRetries(-1) = %d, want unset", *got)
	}
	if got := zerobus.ResolveCreateRetries(zerobus.WithCreateRetries(-1), zerobus.WithCreateRetries(0)); got == nil || *got != 0 {
		t.Errorf("WithCreateRetries(-1), WithCreateRetries(0) = %v, want explicit 0", got)
	}
}

func TestNewRejectsInvalidApplicationName(t *testing.T) {
	tests := []struct {
		name string
		app  string
	}{
		{name: "invalid UTF-8", app: string([]byte{0xff})},
		{name: "NUL", app: "my-app\x00suffix"},
		{name: "newline", app: "my-app\nsuffix"},
		{name: "DEL", app: "my-app\x7f"},
		{name: "non-ASCII", app: "my-app-é"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sdk, err := zerobus.New(
				"https://ws.zerobus.databricks.com",
				"https://ws.databricks.com",
				zerobus.WithApplicationName(tc.app),
			)
			if err == nil {
				_ = sdk.Close()
				t.Fatal("New succeeded, want invalid application-name error")
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
		})
	}
}

// newWithOptions calls New with the test endpoints and closes the SDK on
// success, so callers only check the error.
func newWithOptions(t *testing.T, opts ...zerobus.Option) error {
	t.Helper()
	clearProxyEnvironment(t)
	sdk, err := zerobus.New(
		"https://ws.zerobus.databricks.com",
		"https://ws.databricks.com",
		opts...,
	)
	if err == nil {
		_ = sdk.Close()
	}
	return err
}

func TestUserAgentPutsProducerIDBeforeApplicationName(t *testing.T) {
	p := zerobus.UserAgentPrefix
	tests := []struct {
		name       string
		producerID string
		app        string
		want       string
	}{
		{name: "producer id only", producerID: "team/app-1", want: p + " producer/team/app-1"},
		{name: "producer id and application name", producerID: "team/app-1", app: "my app/1.0", want: p + " producer/team/app-1 my app/1.0"},
		{name: "application name only", app: "my app/1.0", want: p + " my app/1.0"},
		{name: "neither", want: p},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Application name is set first: the wire order must not follow
			// the call order.
			var opts []zerobus.Option
			if tc.app != "" {
				opts = append(opts, zerobus.WithApplicationName(tc.app))
			}
			if tc.producerID != "" {
				opts = append(opts, zerobus.WithProducerID(tc.producerID))
			}
			got, err := zerobus.UserAgent(opts...)
			if err != nil {
				t.Fatalf("UserAgent: %v", err)
			}
			if got != tc.want {
				t.Errorf("UserAgent = %q, want %q", got, tc.want)
			}
			if err := newWithOptions(t, opts...); err != nil {
				t.Errorf("New: %v", err)
			}
		})
	}
}

func TestUserAgentTrimsProducerID(t *testing.T) {
	p := zerobus.UserAgentPrefix
	tests := []struct {
		name       string
		producerID string
		want       string
	}{
		{name: "ASCII whitespace", producerID: "  \tteam/app-1\n ", want: p + " producer/team/app-1"},
		{name: "Unicode whitespace", producerID: "\u00a0team/app-1\u2003", want: p + " producer/team/app-1"},
		{name: "trailing no-break space", producerID: "team\u00a0", want: p + " producer/team"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := zerobus.UserAgent(zerobus.WithProducerID(tc.producerID))
			if err != nil {
				t.Fatalf("UserAgent: %v", err)
			}
			if got != tc.want {
				t.Errorf("UserAgent = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestUserAgentIgnoresBlankProducerID(t *testing.T) {
	p := zerobus.UserAgentPrefix
	for _, id := range []string{"", "   ", " \t\n", "\u00a0\u2003"} {
		got, err := zerobus.UserAgent(zerobus.WithProducerID(id))
		if err != nil {
			t.Fatalf("UserAgent(%q): %v", id, err)
		}
		if got != p {
			t.Errorf("UserAgent(%q) = %q, want %q", id, got, p)
		}
	}

	got, err := zerobus.UserAgent(
		zerobus.WithApplicationName("my app/1.0"),
		zerobus.WithProducerID("   "),
	)
	if err != nil {
		t.Fatalf("UserAgent with application name: %v", err)
	}
	if want := p + " my app/1.0"; got != want {
		t.Errorf("UserAgent with application name = %q, want %q", got, want)
	}
}

func TestUserAgentUsesLastWithProducerID(t *testing.T) {
	p := zerobus.UserAgentPrefix
	tests := []struct {
		name  string
		first string
		last  string
		want  string
	}{
		{name: "new id replaces old", first: "team/app-1", last: "team/app-2", want: p + " producer/team/app-2"},
		{name: "blank clears", first: "team/app-1", last: "   ", want: p},
		// New checks only the final value, so an invalid earlier id is not seen.
		{name: "valid replaces invalid", first: "team a", last: "team/app-2", want: p + " producer/team/app-2"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			opts := []zerobus.Option{zerobus.WithProducerID(tc.first), zerobus.WithProducerID(tc.last)}
			got, err := zerobus.UserAgent(opts...)
			if err != nil {
				t.Fatalf("UserAgent: %v", err)
			}
			if got != tc.want {
				t.Errorf("UserAgent = %q, want %q", got, tc.want)
			}
			if err := newWithOptions(t, opts...); err != nil {
				t.Errorf("New: %v", err)
			}
		})
	}
}

func TestUserAgentAcceptsEveryAllowedProducerIDByte(t *testing.T) {
	id := "AZaz09!#$%&'*+-.^_`|~/"
	got, err := zerobus.UserAgent(zerobus.WithProducerID(id))
	if err != nil {
		t.Fatalf("UserAgent: %v", err)
	}
	if want := zerobus.UserAgentPrefix + " producer/" + id; got != want {
		t.Errorf("UserAgent = %q, want %q", got, want)
	}
}

func TestUserAgentAcceptsProducerIDOf128BytesAfterTrim(t *testing.T) {
	id := strings.Repeat("a", 128)
	want := zerobus.UserAgentPrefix + " producer/" + id
	for _, in := range []string{id, "  " + id + "  "} {
		got, err := zerobus.UserAgent(zerobus.WithProducerID(in))
		if err != nil {
			t.Fatalf("UserAgent(%d bytes): %v", len(in), err)
		}
		if got != want {
			t.Errorf("UserAgent(%d bytes) = %q, want %q", len(in), got, want)
		}
	}
}

func TestNewRejectsInvalidProducerID(t *testing.T) {
	const badByte = "producer_id contains the byte 0x"
	const allowed = "; only ASCII letters, digits and !#$%&'*+-.^_`|~/ are allowed"
	tests := []struct {
		name       string
		producerID string
		// exact is the full cause text when set; otherwise the cause must
		// contain badByte.
		exact string
	}{
		{name: "space", producerID: "team a"},
		{name: "tab", producerID: "team\ta"},
		{name: "open paren", producerID: "team(a"},
		{name: "close paren", producerID: "team)a"},
		{name: "double quote", producerID: "team\"a"},
		{name: "comma", producerID: "team,a"},
		{name: "semicolon", producerID: "team;a"},
		{name: "colon", producerID: "team:a"},
		{name: "less than", producerID: "team<a"},
		{name: "equals", producerID: "team=a"},
		{name: "greater than", producerID: "team>a"},
		{name: "question mark", producerID: "team?a"},
		{name: "at sign", producerID: "team@a"},
		{name: "open bracket", producerID: "team[a"},
		{name: "backslash", producerID: "team\\a"},
		{name: "close bracket", producerID: "team]a"},
		{name: "open brace", producerID: "team{a"},
		{name: "close brace", producerID: "team}a"},
		{name: "newline", producerID: "team\na"},
		{name: "carriage return", producerID: "team\ra"},
		{name: "NUL", producerID: "team\x00a"},
		{name: "control", producerID: "team\x01a", exact: badByte + "01" + allowed},
		{name: "DEL", producerID: "team\x7fa"},
		{name: "two-byte UTF-8", producerID: "teaméa", exact: badByte + "c3" + allowed},
		{name: "three-byte UTF-8", producerID: "team日a"},
		{name: "invalid UTF-8", producerID: "team\xffa"},
		{name: "bad byte alone", producerID: "@"},
		{name: "first bad byte is reported", producerID: "team;a b", exact: badByte + "3b" + allowed},
		{name: "129 bytes", producerID: strings.Repeat("a", 129), exact: "producer_id is 129 bytes; the maximum is 128 bytes"},
		{name: "length checked before bytes", producerID: strings.Repeat("é", 65), exact: "producer_id is 130 bytes; the maximum is 128 bytes"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := newWithOptions(t, zerobus.WithProducerID(tc.producerID))
			if err == nil {
				t.Fatal("New succeeded, want invalid producer-id error")
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
			cause := errors.Unwrap(err)
			if cause == nil {
				t.Fatalf("error %v has no cause", err)
			}
			if tc.exact != "" {
				if cause.Error() != tc.exact {
					t.Errorf("cause = %q, want %q", cause.Error(), tc.exact)
				}
			} else if !strings.Contains(cause.Error(), badByte) {
				t.Errorf("cause = %q, want it to contain %q", cause.Error(), badByte)
			}
		})
	}
}

func TestErrorRetryable(t *testing.T) {
	// A non-retryable underlying error stays non-retryable through the helper.
	if zerobus.Retryable(context.Canceled) {
		t.Error("context.Canceled classified retryable")
	}
	if zerobus.Retryable(nil) {
		t.Error("nil classified retryable")
	}
}

// --- integration test against an in-memory server ---

// echoServer completes the create-stream handshake with a fixed ID, then echoes
// each ingested record's offset back as a durability ack.
type echoServer struct {
	zerobuspb.UnimplementedZerobusServer
	streamID string
	noAcks   bool
	noReady  bool
	// holdCreate, when set, leaves create-stream request N unanswered until the
	// client cancels it, modelling an open attempt that stalls.
	holdCreate int64
	// holdFromCreate leaves this and all later create requests unanswered.
	holdFromCreate int64
	// endAfterCreate, when set, ends the stream with codes.Unavailable right
	// after answering create-stream request N, so the client starts recovery.
	endAfterCreate int64
	// openErr, when set, fails every open with this error after reading the
	// create request, modelling a server that refuses the stream.
	openErr error
	// opens counts EphemeralStream invocations, i.e. open attempts.
	opens   atomic.Int64
	creates chan *zerobuspb.CreateIngestStreamRequest
	ingests chan *zerobuspb.EphemeralStreamRequest
	peers   chan string
	// authorizations, when set, receives every authorization metadata value
	// of each create-stream request.
	authorizations chan []string
	// rejectCode, when not codes.OK, fails every create-stream request with it.
	rejectCode codes.Code
	// createCount counts create-stream requests received, including rejected ones.
	createCount atomic.Int64
	// createHook, when set, runs for create-stream request N after its
	// authorization is recorded; a non-nil result fails that open.
	createHook func(n int64) error
}

func (s *echoServer) EphemeralStream(stream zerobuspb.Zerobus_EphemeralStreamServer) error {
	s.opens.Add(1)
	if s.peers != nil {
		p, ok := peer.FromContext(stream.Context())
		if !ok {
			return errors.New("missing gRPC peer")
		}
		s.peers <- p.Addr.String()
	}
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	if req.GetCreateStream() == nil {
		return io.ErrUnexpectedEOF
	}
	createNumber := s.createCount.Add(1)
	if s.authorizations != nil {
		md, _ := metadata.FromIncomingContext(stream.Context())
		s.authorizations <- md.Get("authorization")
	}
	if s.openErr != nil {
		return s.openErr
	}
	if s.createHook != nil {
		if err := s.createHook(createNumber); err != nil {
			return err
		}
	}
	if s.rejectCode != codes.OK {
		return status.Error(s.rejectCode, "credentials rejected")
	}
	if s.creates != nil {
		s.creates <- proto.Clone(req.GetCreateStream()).(*zerobuspb.CreateIngestStreamRequest)
	}
	if s.noReady || (s.holdCreate != 0 && createNumber == s.holdCreate) ||
		(s.holdFromCreate != 0 && createNumber >= s.holdFromCreate) {
		<-stream.Context().Done()
		return stream.Context().Err()
	}
	if err := stream.Send(&zerobuspb.EphemeralStreamResponse{
		Payload: &zerobuspb.EphemeralStreamResponse_CreateStreamResponse{
			CreateStreamResponse: &zerobuspb.CreateIngestStreamResponse{
				StreamId: proto.String(s.streamID),
			},
		},
	}); err != nil {
		return err
	}
	if s.endAfterCreate != 0 && createNumber == s.endAfterCreate {
		return status.Error(codes.Unavailable, "stream ended by test server")
	}
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return err
		}
		if s.noAcks {
			continue
		}
		// Ack single records and batches alike by echoing the wire offset the
		// sender stamped on the request.
		var offset *int64
		if ingest := req.GetIngestRecord(); ingest != nil {
			offset = ingest.OffsetId
		} else if batch := req.GetIngestRecordBatch(); batch != nil {
			offset = batch.OffsetId
		} else {
			continue
		}
		if s.ingests != nil {
			s.ingests <- proto.Clone(req).(*zerobuspb.EphemeralStreamRequest)
		}
		if err := stream.Send(&zerobuspb.EphemeralStreamResponse{
			Payload: &zerobuspb.EphemeralStreamResponse_IngestRecordResponse{
				IngestRecordResponse: &zerobuspb.IngestRecordResponse{
					DurabilityAckUpToOffset: offset,
				},
			},
		}); err != nil {
			return err
		}
	}
}

type trackedTCPConn struct {
	net.Conn
	closed    chan struct{}
	closeOnce sync.Once
}

func (c *trackedTCPConn) Close() error {
	c.closeOnce.Do(func() { close(c.closed) })
	return c.Conn.Close()
}

func trackedTCPDialer(endpoint string, conns chan<- *trackedTCPConn) func(context.Context, string) (net.Conn, error) {
	return func(ctx context.Context, _ string) (net.Conn, error) {
		conn, err := (&net.Dialer{}).DialContext(ctx, "tcp", endpoint)
		if err != nil {
			return nil, err
		}
		tracked := &trackedTCPConn{Conn: conn, closed: make(chan struct{})}
		conns <- tracked
		return tracked, nil
	}
}

func waitForTrackedTCPConn(t *testing.T, conns <-chan *trackedTCPConn) *trackedTCPConn {
	t.Helper()
	select {
	case conn := <-conns:
		return conn
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TCP connection")
		return nil
	}
}

func waitForTrackedTCPConnClose(t *testing.T, conn *trackedTCPConn) {
	t.Helper()
	select {
	case <-conn.closed:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for TCP connection to close")
	}
}

// serveEchoServer serves server on a loopback listener until the test ends.
func serveEchoServer(t *testing.T, server *echoServer) net.Listener {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	gsrv := grpc.NewServer()
	zerobuspb.RegisterZerobusServer(gsrv, server)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := gsrv.Serve(listener); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("gRPC server: %v", err)
		}
	}()
	t.Cleanup(func() {
		gsrv.Stop()
		<-done
	})
	return listener
}

// The recovery timeout bounds every open attempt, including the one that must
// succeed, so it leaves headroom well above a loopback handshake.
const redialTestRecoveryTimeout = 2 * time.Second

// TestCreateStreamRedialsStalledRecoveryAttempt ends a live stream on conn1 so
// recovery starts. The first recovery attempt stalls on conn1, which was up when
// it started, so the retry must dial a new connection.
func TestCreateStreamRedialsStalledRecoveryAttempt(t *testing.T) {
	clientConns := make(chan *trackedTCPConn, 4)
	server := &echoServer{
		streamID:       "redial-stalled-recovery",
		endAfterCreate: 1,
		holdCreate:     2,
		peers:          make(chan string, 4),
	}
	listener := serveEchoServer(t, server)

	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///redial-test",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(trackedTCPDialer(listener.Addr().String(), clientConns)),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc",
		zerobus.WithConnectionPerStream(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
		zerobus.WithRecoveryBackoff(time.Millisecond),
	)
	cancel()
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}

	var peers [3]string
	for i := range peers {
		select {
		case peers[i] = <-server.peers:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for open attempt %d", i+1)
		}
	}
	conn1 := waitForTrackedTCPConn(t, clientConns)
	conn2 := waitForTrackedTCPConn(t, clientConns)
	if conn1.LocalAddr().String() != peers[0] || peers[1] != peers[0] {
		t.Fatalf("stalled recovery attempt used peer %q; stream opened on %q, want both on %q",
			peers[1], peers[0], conn1.LocalAddr())
	}
	if conn2.LocalAddr().String() != peers[2] || peers[2] == peers[1] {
		t.Fatalf("retry peer = %q, want a new connection distinct from stalled peer %q",
			peers[2], peers[1])
	}
	waitForTrackedTCPConnClose(t, conn1)
	select {
	case <-conn2.closed:
		t.Fatal("current connection closed before stream close")
	default:
	}

	ingestCtx, cancelIngest := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelIngest()
	off, err := st.IngestRecordOffset([]byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("IngestRecordOffset after recovery: %v", err)
	}
	if err := st.WaitForOffsetContext(ingestCtx, off); err != nil {
		t.Fatalf("WaitForOffset after recovery: %v", err)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Stream.Close: %v", err)
	}
	waitForTrackedTCPConnClose(t, conn2)
}

// TestCreateStreamReusesFreshConnectionAfterOpenTimeout holds the first open on a
// freshly dialed connection past the timeout. That connection was not up when the
// attempt started, so the retry must reuse it instead of dialing again.
func TestCreateStreamReusesFreshConnectionAfterOpenTimeout(t *testing.T) {
	clientConns := make(chan *trackedTCPConn, 4)
	server := &echoServer{
		streamID:   "reuse-fresh-connection",
		holdCreate: 1,
		peers:      make(chan string, 4),
	}
	listener := serveEchoServer(t, server)

	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///reuse-test",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(trackedTCPDialer(listener.Addr().String(), clientConns)),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc",
		zerobus.WithConnectionPerStream(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
		zerobus.WithRecoveryBackoff(time.Millisecond),
		zerobus.WithCreateRetries(1),
	)
	cancel()
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}

	var peers [2]string
	for i := range peers {
		select {
		case peers[i] = <-server.peers:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for open attempt %d", i+1)
		}
	}
	if peers[0] != peers[1] {
		t.Fatalf("open attempts used peers %q and %q, want one shared connection", peers[0], peers[1])
	}
	conn := waitForTrackedTCPConn(t, clientConns)
	if conn.LocalAddr().String() != peers[0] {
		t.Fatalf("connection peer = %q, want %q", conn.LocalAddr(), peers[0])
	}
	if n := len(clientConns); n != 0 {
		t.Fatalf("TCP dials = %d, want 1", n+1)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Stream.Close: %v", err)
	}
	waitForTrackedTCPConnClose(t, conn)
}

// stallingHeadersProvider stalls its second GetHeaders call until the attempt's
// context expires, and answers every other call at once.
type stallingHeadersProvider struct {
	calls   atomic.Int64
	stalled chan struct{}
	// cachedAfterDone makes the stalled call return cached headers with a nil
	// error once its context is done, instead of the context error.
	cachedAfterDone bool
}

func (p *stallingHeadersProvider) GetHeaders(ctx context.Context, _ string) (map[string]string, error) {
	headers := map[string]string{"authorization": "Bearer test"}
	if p.calls.Add(1) == 2 {
		close(p.stalled)
		<-ctx.Done()
		if p.cachedAfterDone {
			return headers, nil
		}
		return nil, ctx.Err()
	}
	return headers, nil
}

func (p *stallingHeadersProvider) Invalidate(context.Context, string) {}

// runHeadersStallRecovery ends a live stream so recovery starts, then stalls the
// first recovery attempt while it fetches headers, before its RPC starts.
func runHeadersStallRecovery(t *testing.T, cachedAfterDone bool) {
	clientConns := make(chan *trackedTCPConn, 4)
	server := &echoServer{
		streamID:       "keep-on-header-stall",
		endAfterCreate: 1,
		peers:          make(chan string, 4),
	}
	listener := serveEchoServer(t, server)

	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///headers-stall-test",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(trackedTCPDialer(listener.Addr().String(), clientConns)),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc",
		zerobus.WithConnectionPerStream(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })

	headers := &stallingHeadersProvider{stalled: make(chan struct{}), cachedAfterDone: cachedAfterDone}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", headers,
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
		zerobus.WithRecoveryBackoff(time.Millisecond),
	)
	cancel()
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}

	select {
	case <-headers.stalled:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the recovery attempt to fetch headers")
	}
	conn := waitForTrackedTCPConn(t, clientConns)

	ingestCtx, cancelIngest := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelIngest()
	off, err := st.IngestRecordOffset([]byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("IngestRecordOffset after recovery: %v", err)
	}
	if err := st.WaitForOffsetContext(ingestCtx, off); err != nil {
		t.Fatalf("WaitForOffset after recovery: %v", err)
	}

	var peers [2]string
	for i := range peers {
		select {
		case peers[i] = <-server.peers:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for create attempt %d", i+1)
		}
	}
	if peers[0] != peers[1] || conn.LocalAddr().String() != peers[0] {
		t.Fatalf("create attempts used peers %q and %q, want the one connection %q",
			peers[0], peers[1], conn.LocalAddr())
	}
	if n := len(clientConns); n != 0 {
		t.Fatalf("TCP dials = %d, want 1", n+1)
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Stream.Close: %v", err)
	}
	waitForTrackedTCPConnClose(t, conn)
}

// TestCreateStreamKeepsConnectionWhenHeadersStall covers a headers fetch that
// fails with the attempt's context error. The retry must reuse the connection.
func TestCreateStreamKeepsConnectionWhenHeadersStall(t *testing.T) {
	runHeadersStallRecovery(t, false)
}

// TestCreateStreamKeepsConnectionWhenHeadersReturnAfterDeadline covers a headers
// provider that returns cached headers with a nil error after the attempt's
// context expires. The attempt must still count as timed out, without starting an
// RPC, and the retry must reuse the connection.
func TestCreateStreamKeepsConnectionWhenHeadersReturnAfterDeadline(t *testing.T) {
	runHeadersStallRecovery(t, true)
}

// TestSharedConnectionSurvivesTimedOutSecondStream opens a second stream on a
// shared connection that the first stream is using, and holds its first open
// past the timeout. The timeout must not close the shared connection, so the
// first stream keeps working.
func TestSharedConnectionSurvivesTimedOutSecondStream(t *testing.T) {
	clientConns := make(chan *trackedTCPConn, 4)
	server := &echoServer{
		streamID:   "shared-connection-stall",
		holdCreate: 2,
		peers:      make(chan string, 8),
	}
	listener := serveEchoServer(t, server)

	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///shared-stall-test",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(trackedTCPDialer(listener.Addr().String(), clientConns)),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
			))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc",
		zerobus.WithConnectionPerStream(false))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	first, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
	)
	cancel()
	if err != nil {
		t.Fatalf("first CreateStreamWithProvider: %v", err)
	}

	ctx, cancel = context.WithTimeout(context.Background(), 10*time.Second)
	second, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
		zerobus.WithRecoveryBackoff(time.Millisecond),
		zerobus.WithCreateRetries(1),
	)
	cancel()
	if err != nil {
		t.Fatalf("second CreateStreamWithProvider: %v", err)
	}

	var peers [3]string
	for i := range peers {
		select {
		case peers[i] = <-server.peers:
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for create attempt %d", i+1)
		}
	}
	if peers[0] != peers[1] || peers[1] != peers[2] {
		t.Fatalf("create attempts used peers %q, %q, %q, want one shared connection",
			peers[0], peers[1], peers[2])
	}
	conn := waitForTrackedTCPConn(t, clientConns)
	if n := len(clientConns); n != 0 {
		t.Fatalf("TCP dials = %d, want 1", n+1)
	}
	select {
	case <-conn.closed:
		t.Fatal("shared connection closed by a timed-out open")
	default:
	}

	ingestCtx, cancelIngest := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancelIngest()
	off, err := first.IngestRecordOffset([]byte(`{"id":1}`))
	if err != nil {
		t.Fatalf("first stream IngestRecordOffset: %v", err)
	}
	if err := first.WaitForOffsetContext(ingestCtx, off); err != nil {
		t.Fatalf("first stream WaitForOffset: %v", err)
	}

	if err := second.Close(); err != nil {
		t.Fatalf("second Stream.Close: %v", err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("first Stream.Close: %v", err)
	}
}

// TestCreateStreamKeepsDialInProgressAfterOpenTimeout blocks the first TCP dial
// past the first open attempt's timeout. The retry must reuse that dial instead
// of discarding the connection, so only one dial happens.
func TestCreateStreamKeepsDialInProgressAfterOpenTimeout(t *testing.T) {
	server := &echoServer{streamID: "keep-dial-in-progress", peers: make(chan string, 4)}
	listener := serveEchoServer(t, server)

	releaseFirstDial := make(chan struct{})
	var dials atomic.Int64
	dialer := func(ctx context.Context, _ string) (net.Conn, error) {
		if dials.Add(1) == 1 {
			select {
			case <-releaseFirstDial:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", listener.Addr().String())
	}

	// The first attempt's stream call reports its error before the retry starts,
	// and the retry's stream call releases the blocked dial.
	var attempts atomic.Int64
	firstAttemptErr := make(chan error, 1)
	intercept := func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn,
		method string, streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		switch attempts.Add(1) {
		case 1:
			s, err := streamer(ctx, desc, cc, method, opts...)
			firstAttemptErr <- err
			return s, err
		case 2:
			close(releaseFirstDial)
		}
		return streamer(ctx, desc, cc, method, opts...)
	}

	dial := func() (*transport.Conn, error) {
		return transport.Dial("passthrough:///keep-dial-test",
			transport.WithGRPCDialOptions(
				grpc.WithContextDialer(dialer),
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithStreamInterceptor(intercept),
			))
	}
	sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc",
		zerobus.WithConnectionPerStream(true))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"}),
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
		zerobus.WithRecoveryTimeout(redialTestRecoveryTimeout),
		zerobus.WithRecoveryBackoff(time.Millisecond),
		zerobus.WithCreateRetries(1),
	)
	cancel()
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}

	select {
	case err := <-firstAttemptErr:
		if err == nil {
			t.Fatal("first open attempt succeeded while its dial was blocked")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for first open attempt")
	}
	if got := dials.Load(); got != 1 {
		t.Fatalf("TCP dials = %d, want 1 (retry must continue the pending dial)", got)
	}
	if got := server.createCount.Load(); got != 1 {
		t.Fatalf("create requests = %d, want 1", got)
	}
	select {
	case <-server.peers:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for the open attempt to reach the server")
	}

	if err := st.Close(); err != nil {
		t.Fatalf("Stream.Close: %v", err)
	}
}

func TestConnectionPerStreamModes(t *testing.T) {
	for _, tc := range []struct {
		name            string
		opts            []zerobus.Option
		wantConnections int
	}{
		{name: "default dedicated", wantConnections: 4},
		{name: "explicit dedicated", opts: []zerobus.Option{zerobus.WithConnectionPerStream(true)}, wantConnections: 4},
		{name: "shared", opts: []zerobus.Option{zerobus.WithConnectionPerStream(false)}, wantConnections: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := &echoServer{streamID: "connection-mode-test", peers: make(chan string, 4)}
			gsrv := grpc.NewServer()
			zerobuspb.RegisterZerobusServer(gsrv, server)
			done := make(chan struct{})
			go func() {
				defer close(done)
				if err := gsrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
					t.Errorf("gRPC server: %v", err)
				}
			}()
			t.Cleanup(func() {
				gsrv.Stop()
				<-done
			})

			dial := func() (*transport.Conn, error) {
				return transport.Dial(lis.Addr().String(),
					transport.WithGRPCDialOptions(grpc.WithTransportCredentials(insecure.NewCredentials())))
			}
			sdk, err := zerobus.NewWithDial(dial, "https://zerobus", "https://uc", tc.opts...)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = sdk.Close() })
			provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test"})

			peers := make([]string, 4)
			streams := make([]*zerobus.Stream, 0, len(peers))
			for i := range peers {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
					zerobus.WithJSON(), zerobus.WithWaitForReady())
				cancel()
				if err != nil {
					t.Fatalf("CreateStreamWithProvider[%d]: %v", i, err)
				}
				t.Cleanup(func() { _ = st.Close() })
				streams = append(streams, st)
				peers[i] = <-server.peers
			}
			seen := make(map[string]struct{})
			for i, addr := range peers {
				seen[addr] = struct{}{}
				if tc.wantConnections == 1 && addr != peers[0] {
					t.Errorf("stream %d used %q, want shared peer %q", i, addr, peers[0])
				}
			}
			if len(seen) != tc.wantConnections {
				t.Errorf("used %d TCP connections, want %d", len(seen), tc.wantConnections)
			}
			if err := streams[0].Close(); err != nil {
				t.Fatalf("close first stream: %v", err)
			}
			if _, err := streams[1].IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
				t.Fatalf("ingest on surviving stream: %v", err)
			}
			if err := streams[1].Flush(); err != nil {
				t.Fatalf("flush surviving stream: %v", err)
			}
			if err := sdk.Close(); err != nil {
				t.Fatalf("SDK.Close: %v", err)
			}
		})
	}
}

func TestNewSendsComposedUserAgent(t *testing.T) {
	// New always dials with TLS, so the gRPC server reuses the httptest
	// certificate (valid for 127.0.0.1).
	certSrv := httptest.NewTLSServer(http.NotFoundHandler())
	cert := certSrv.TLS.Certificates[0]
	roots := x509.NewCertPool()
	roots.AddCert(certSrv.Certificate())
	certSrv.Close()

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	userAgents := make(chan []string, 1)
	gsrv := grpc.NewServer(
		grpc.Creds(credentials.NewServerTLSFromCert(&cert)),
		grpc.StreamInterceptor(func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			md, _ := metadata.FromIncomingContext(ss.Context())
			select {
			case userAgents <- md.Get("user-agent"):
			default:
			}
			return handler(srv, ss)
		}),
	)
	zerobuspb.RegisterZerobusServer(gsrv, &echoServer{streamID: "user-agent-test"})
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := gsrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("gRPC server: %v", err)
		}
	}()
	t.Cleanup(func() {
		gsrv.Stop()
		<-done
	})

	sdk, err := zerobus.New("https://"+lis.Addr().String(), "https://uc",
		zerobus.WithTLSConfig(&tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12}),
		zerobus.WithApplicationName("my-app/1.0"),
		zerobus.WithProducerID("team/app-1"),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	// The documented behavior: grpc-go drops a provider user-agent.
	provider := zerobus.NewStaticHeadersProvider(map[string]string{
		"authorization": "Bearer test",
		"user-agent":    "provider/1.0",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	t.Cleanup(func() { _ = st.Close() })

	got := <-userAgents
	// grpc-go appends its own token after the value New sets.
	want := zerobus.UserAgentPrefix + " producer/team/app-1 my-app/1.0 grpc-go/"
	if len(got) != 1 || !strings.HasPrefix(got[0], want) {
		t.Errorf("user-agent = %q, want one value starting with %q", got, want)
	}
	for _, value := range got {
		if strings.Contains(value, "provider/1.0") {
			t.Errorf("user-agent = %q, want no provider user-agent", got)
		}
	}
}

func dialEcho(t *testing.T, srv *echoServer) *transport.Conn {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	gsrv := grpc.NewServer()
	zerobuspb.RegisterZerobusServer(gsrv, srv)
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := gsrv.Serve(lis); err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Errorf("fake server stopped: %v", err)
		}
	}()
	t.Cleanup(func() {
		gsrv.Stop()
		<-done
	})
	dialer := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return lis.DialContext(ctx)
	})
	// bufconn carries no TLS; auth rides plaintext metadata, which is fine for an
	// in-memory test server. Insecure creds are injected via the pass-through gRPC
	// dial options rather than the transport's test-only WithInsecure hook.
	conn, err := transport.Dial("passthrough:///bufnet",
		transport.WithGRPCDialOptions(dialer, grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	if err != nil {
		t.Fatalf("Dial: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	return conn
}

func TestStreamOpenAttemptDeadlineStatus(t *testing.T) {
	server := &echoServer{noReady: true}
	conn := dialEcho(t, server)
	sdk := zerobus.NewWithConn(conn, "https://zerobus", "https://workspace")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithRecoveryTimeout(200*time.Millisecond),
		zerobus.WithRecovery(zerobus.RecoveryDisabled))
	if st != nil || err == nil {
		t.Fatalf("CreateStreamWithProvider = (%v, %v), want timeout", st, err)
	}
	const want = "zerobus: CreateStreamWithProvider: stream: recovery exhausted after 1 attempt(s): stream: open budget exceeded: stream: open: transport: open \"main.sales.orders\": await ready response: context deadline exceeded"
	if err.Error() != want || status.Code(err) != codes.DeadlineExceeded ||
		!zerobus.Retryable(err) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error = %v, code = %v, retryable = %v; want %q, DeadlineExceeded, retryable and deadline cause",
			err, status.Code(err), zerobus.Retryable(err), want)
	}
	if n := server.createCount.Load(); n != 1 {
		t.Fatalf("open attempts = %d, want 1", n)
	}
}

func TestStreamOpenHeaderDeadlineStatus(t *testing.T) {
	server := &echoServer{}
	conn := dialEcho(t, server)
	sdk := zerobus.NewWithConn(conn, "https://zerobus", "https://workspace")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := &countingProvider{block: true}
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithRecoveryTimeout(100*time.Millisecond),
		zerobus.WithRecovery(zerobus.RecoveryDisabled))
	if st != nil || err == nil || !strings.Contains(err.Error(), "stream: open budget exceeded: stream: open:") ||
		status.Code(err) != codes.DeadlineExceeded || !zerobus.Retryable(err) ||
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CreateStreamWithProvider = (%v, %v), code = %v; want retryable header deadline", st, err, status.Code(err))
	}
	if n := server.createCount.Load(); n != 0 {
		t.Fatalf("create requests = %d, want 0", n)
	}
}

func TestStreamRecoveryOpenAttemptDeadlineStatus(t *testing.T) {
	server := &echoServer{streamID: "recovery", endAfterCreate: 1, holdFromCreate: 2}
	conn := dialEcho(t, server)
	sdk := zerobus.NewWithConn(conn, "https://zerobus", "https://workspace")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithRecoveryTimeout(200*time.Millisecond),
		zerobus.WithRecoveryBackoff(time.Millisecond), zerobus.WithRecoveryRetries(1))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	waitFor(t, st.IsClosed, "recovery timeout")
	err = st.Flush()
	if err == nil || !strings.Contains(err.Error(), "stream: open budget exceeded: stream: open:") ||
		status.Code(err) != codes.DeadlineExceeded || !zerobus.Retryable(err) ||
		!errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Flush = %v, code = %v, retryable = %v; want retryable open deadline", err, status.Code(err), zerobus.Retryable(err))
	}
	if n := server.createCount.Load(); n != 3 {
		t.Fatalf("open attempts = %d, want 3", n)
	}
}

func TestStreamLackOfAckDeadlineStatus(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "no-acks", noAcks: true})
	sdk := zerobus.NewWithConn(conn, "https://zerobus", "https://workspace")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithRecovery(zerobus.RecoveryDisabled),
		zerobus.WithLackOfAckTimeout(100*time.Millisecond), zerobus.WithFlushTimeout(5*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if _, err := st.IngestJSONOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatal(err)
	}
	err = st.Flush()
	const want = "zerobus: Flush: stream: recovery exhausted after 1 attempt(s): stream: no ack from server for 100ms"
	if err == nil || err.Error() != want || status.Code(err) != codes.DeadlineExceeded || !zerobus.Retryable(err) {
		t.Fatalf("Flush = %v, code = %v, retryable = %v; want %q and retryable deadline", err, status.Code(err), zerobus.Retryable(err), want)
	}
}

func TestStreamWaitDeadlineStatus(t *testing.T) {
	for _, operation := range []string{"flush", "wait", "close"} {
		t.Run(operation, func(t *testing.T) {
			st := newNoAckStream(t, 100*time.Millisecond)
			offset, err := st.IngestJSONOffset([]byte(`{"id":1}`))
			if err != nil {
				t.Fatal(err)
			}
			var op string
			switch operation {
			case "flush":
				op, err = "Flush", st.Flush()
			case "wait":
				op, err = "WaitForOffset", st.WaitForOffset(offset)
			case "close":
				op, err = "Close", st.Close()
			}
			want := "zerobus: " + op + ": context deadline exceeded"
			if err == nil || err.Error() != want || status.Code(err) != codes.DeadlineExceeded ||
				zerobus.Retryable(err) || !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("error = %v, code = %v, retryable = %v; want %q, non-retryable deadline", err, status.Code(err), zerobus.Retryable(err), want)
			}
		})
	}
}

// A caller's context that ends before FlushTimeout keeps its own error: it is
// not reported as the SDK's DeadlineExceeded timeout.
func TestStreamWaitCallerContextKeepsItsError(t *testing.T) {
	expired, cancelExpired := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancelExpired()
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	for _, tc := range []struct {
		name string
		ctx  context.Context
		want error
	}{
		{"expired deadline", expired, context.DeadlineExceeded},
		{"cancelled", cancelled, context.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// The context has already ended, so any FlushTimeout longer than an instant
			// shows which one ended the wait; Close at cleanup waits this long.
			st := newNoAckStream(t, time.Second)
			offset, err := st.IngestJSONOffset([]byte(`{"id":1}`))
			if err != nil {
				t.Fatal(err)
			}
			err = st.WaitForOffsetContext(tc.ctx, offset)
			if !errors.Is(err, tc.want) || status.Code(err) == codes.DeadlineExceeded || zerobus.Retryable(err) {
				t.Fatalf("error = %v, code = %v, retryable = %v; want %v without the DeadlineExceeded code", err, status.Code(err), zerobus.Retryable(err), tc.want)
			}
		})
	}
}

// newNoAckStream opens a JSON stream on a server that never acknowledges.
func newNoAckStream(t *testing.T, flushTimeout time.Duration) *zerobus.Stream {
	t.Helper()
	conn := dialEcho(t, &echoServer{streamID: "no-acks", noAcks: true})
	sdk := zerobus.NewWithConn(conn, "https://zerobus", "https://workspace")
	t.Cleanup(func() { _ = sdk.Close() })
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithFlushTimeout(flushTimeout),
		zerobus.WithLackOfAckTimeout(5*time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st
}

func TestStreamIngestFlushClose(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-xyz"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")

	provider := zerobus.NewStaticHeadersProvider(map[string]string{
		"authorization": "Bearer test-token",
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer stream.Close()

	if stream.ID() == "" {
		t.Error("stream ID is empty")
	}

	var last int64
	for i := 0; i < 100; i++ {
		off, err := stream.IngestRecordOffset([]byte(`{"id":1}`))
		if err != nil {
			t.Fatalf("IngestRecordOffset[%d]: %v", i, err)
		}
		last = off
	}
	if last != 99 {
		t.Errorf("last offset = %d, want 99", last)
	}

	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	if err := stream.WaitForOffset(last); err != nil {
		t.Fatalf("WaitForOffset(%d): %v", last, err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if !stream.IsClosed() {
		t.Error("IsClosed = false after Close")
	}
}

func TestStreamBatchIngest(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-batch"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer stream.Close()

	// Empty batch is a no-op returning -1.
	if off, err := stream.IngestRecordsOffset(nil); err != nil || off != -1 {
		t.Fatalf("empty IngestRecordsOffset = (%d, %v), want (-1, nil)", off, err)
	}

	off, err := stream.IngestRecordsOffset([][]byte{[]byte(`{"a":1}`), []byte(`{"b":2}`)})
	if err != nil {
		t.Fatalf("IngestRecordsOffset: %v", err)
	}
	if off != 0 {
		t.Errorf("batch offset = %d, want 0", off)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush: %v", err)
	}
}

// WithCreateRetries(0) fails stream creation on the first retryable open
// failure, end to end: the server refuses the open with Unavailable,
// CreateStreamWithProvider returns that retryable failure, and exactly one
// open attempt is made even though recovery is enabled at its default budget.
func TestCreateStreamCreateRetriesZeroFailsOnFirstOpenFailure(t *testing.T) {
	server := &echoServer{
		streamID: "create-retries-zero",
		openErr:  status.Error(codes.Unavailable, "server under pressure"),
	}
	conn := dialEcho(t, server)
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer test-token"})

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	stream, err := sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithCreateRetries(0), zerobus.WithWaitForReady())
	if err == nil {
		_ = stream.Close()
		t.Fatal("CreateStreamWithProvider succeeded, want the refused first open")
	}
	if stream != nil {
		t.Errorf("stream = %v, want nil on failed creation", stream)
	}
	if !zerobus.Retryable(err) {
		t.Errorf("error %v is not retryable, want the retryable open failure", err)
	}
	var eb *zerobus.Error
	if !errors.As(err, &eb) || eb.Op != "CreateStreamWithProvider" {
		t.Errorf("error %v is not a CreateStreamWithProvider *zerobus.Error", err)
	}
	if got := server.opens.Load(); got != 1 {
		t.Errorf("open attempts = %d, want 1 with CreateRetries = 0", got)
	}
}

// ucTokenServer is a stand-in for the Unity Catalog OIDC token endpoint that
// counts how many client-credentials mints it served.
type ucTokenServer struct {
	mints atomic.Int64
}

func (s *ucTokenServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/oidc/v1/token" {
		http.NotFound(w, r)
		return
	}
	s.mints.Add(1)
	w.Header().Set("Content-Type", "application/json")
	_, _ = io.WriteString(w, `{"access_token":"minted-token","expires_in":3600}`)
}

func TestCreateStreamSharesTokenCacheAcrossStreams(t *testing.T) {
	uc := &ucTokenServer{}
	ucSrv := httptest.NewServer(uc)
	defer ucSrv.Close()

	conn := dialEcho(t, &echoServer{streamID: "stream-oauth"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", ucSrv.URL)
	defer sdk.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Two streams on the same table with the same credentials must reuse one
	// minted token rather than each provider caching its own.
	for i := 0; i < 2; i++ {
		st, err := sdk.CreateStream(ctx, "main.sales.orders", "client-id", "client-secret", zerobus.WithJSON())
		if err != nil {
			t.Fatalf("CreateStream[%d]: %v", i, err)
		}
		if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
			t.Fatalf("IngestRecordOffset[%d]: %v", i, err)
		}
		// Flushing forces the background open — and therefore the token mint —
		// to have completed before the next stream is created.
		if err := st.Flush(); err != nil {
			t.Fatalf("Flush[%d]: %v", i, err)
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close[%d]: %v", i, err)
		}
	}
	if got := uc.mints.Load(); got != 1 {
		t.Errorf("token mints = %d, want 1 (cache shared across streams)", got)
	}
}

// A late rejection of a token that another stream already replaced must not
// drop the newer cached token.
func TestCreateStreamLateAuthRejectionKeepsNewerToken(t *testing.T) {
	uc, mints := newTokenEndpoint(t, http.StatusOK, 3600)
	arrived := make(chan struct{})
	release := make(chan struct{})
	var releaseOnce sync.Once
	releaseCreate := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(releaseCreate)
	rejected := status.Error(codes.Unauthenticated, "credentials rejected")
	// Create 1 (the older stream) is held, then rejected. Create 2 (the newer
	// stream) is rejected, its retry (create 3) opens, and the older stream's
	// retry (create 4) opens.
	srv := &echoServer{
		streamID:       "stream-late-rejection",
		authorizations: make(chan []string, 8),
		createHook: func(n int64) error {
			switch n {
			case 1:
				close(arrived)
				<-release
				return rejected
			case 2:
				return rejected
			}
			return nil
		},
	}
	sdk := zerobus.NewWithConn(dialEcho(t, srv), "https://ws.zerobus.databricks.com", uc.URL)
	t.Cleanup(func() { _ = sdk.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	create := func() (*zerobus.Stream, error) {
		return sdk.CreateStream(ctx, "main.sales.orders", "client-id", "client-secret",
			zerobus.WithJSON(), zerobus.WithWaitForReady(), zerobus.WithRecoveryBackoff(time.Millisecond))
	}

	older := make(chan error, 1)
	go func() {
		st, err := create()
		if err == nil {
			err = st.Close()
		}
		older <- err
	}()
	select {
	case <-arrived:
	case <-ctx.Done():
		t.Fatal("the older stream's create never reached the server")
	}

	st, err := create()
	if err != nil {
		t.Fatalf("newer stream: %v", err)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("newer stream close: %v", err)
	}
	releaseCreate()
	if err := <-older; err != nil {
		t.Fatalf("older stream: %v", err)
	}

	if n := mints.Load(); n != 2 {
		t.Fatalf("token mints = %d, want 2", n)
	}
	want := []string{"Bearer tok-1", "Bearer tok-1", "Bearer tok-2", "Bearer tok-2"}
	for i, w := range want {
		got := <-srv.authorizations
		if len(got) != 1 || got[0] != w {
			t.Errorf("create %d authorization = %v, want %q", i+1, got, w)
		}
	}
}

func TestCreateStreamRejectsInvalidArguments(t *testing.T) {
	var dials atomic.Int64
	dial := func() (*transport.Conn, error) {
		dials.Add(1)
		return nil, errors.New("unexpected dial")
	}
	sdk, err := zerobus.NewWithDial(dial, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	if err != nil {
		t.Fatalf("NewWithDial: %v", err)
	}
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	jsonOpts := []zerobus.StreamOption{zerobus.WithJSON()}
	tests := []struct {
		name  string
		table string
		opts  []zerobus.StreamOption
		want  string
	}{
		{name: "empty table name", table: "", want: "table name is required"},
		{name: "blank table name", table: "   ", want: "table name is required"},
		{
			name:  "one-part table name",
			table: "orders",
			opts:  jsonOpts,
			want:  `table name must be catalog.schema.table, got "orders"`,
		},
		{
			name:  "default proto without descriptor",
			table: "main.sales.orders",
			want:  "WithProto requires a non-empty descriptor proto",
		},
		{
			name:  "proto without descriptor",
			table: "main.sales.orders",
			opts:  []zerobus.StreamOption{zerobus.WithProto(nil)},
			want:  "WithProto requires a non-empty descriptor proto",
		},
		{
			name:  "malformed descriptor",
			table: "main.sales.orders",
			opts:  []zerobus.StreamOption{zerobus.WithProto([]byte("bad descriptor"))},
			want:  "CreateStreamWithProvider: WithProto descriptor is not a valid DescriptorProto: ",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			st, err := sdk.CreateStreamWithProvider(context.Background(), tc.table, provider, tc.opts...)
			if err == nil {
				_ = st.Close()
				t.Fatal("CreateStreamWithProvider succeeded, want a validation error")
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
			if !strings.Contains(err.Error(), tc.want) {
				t.Errorf("error = %q, want it to contain %q", err, tc.want)
			}
		})
	}
	// The OAuth entry point shares the check and rejects before any mint.
	st, err := sdk.CreateStream(context.Background(), "orders", "client-id", "client-secret", jsonOpts...)
	if err == nil {
		_ = st.Close()
		t.Fatal("CreateStream succeeded, want a validation error")
	}
	const wantTable = `table name must be catalog.schema.table, got "orders"`
	if zerobus.Retryable(err) || !strings.Contains(err.Error(), wantTable) {
		t.Errorf("CreateStream error = %v, want a permanent %q", err, wantTable)
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Errorf("SDK tracks %d streams, want 0 after rejected creates", n)
	}
	if n := dials.Load(); n != 0 {
		t.Errorf("SDK dialed %d times, want 0 after rejected creates", n)
	}
}

// A provider that may refresh its credential keeps its one retry of the first
// open after an auth rejection.
func TestCreateStreamAuthRejectionRetriesRefreshableProvider(t *testing.T) {
	const token = "static-test-token"
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer " + token})
	testCreateStreamAuthRejection(t, 2, token,
		func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
			return sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, opts...)
		})
}

// A caller's provider keeps that retry even if it has a CanRefresh method that
// returns false; the SDK never calls the method.
func TestCreateStreamAuthRejectionIgnoresProviderCanRefreshMethod(t *testing.T) {
	const token = "custom-test-token"
	provider := &canRefreshMethodProvider{
		HeadersProvider: zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer " + token}),
	}
	testCreateStreamAuthRejection(t, 2, token,
		func(ctx context.Context, sdk *zerobus.SDK, opts ...zerobus.StreamOption) (*zerobus.Stream, error) {
			return sdk.CreateStreamWithProvider(ctx, "main.sales.orders", provider, opts...)
		})
	if got := provider.canRefreshCalls.Load(); got != 0 {
		t.Fatalf("CanRefresh calls = %d, want 0", got)
	}
}

// canRefreshMethodProvider wraps a HeadersProvider with a CanRefresh method
// that returns false and counts its calls.
type canRefreshMethodProvider struct {
	zerobus.HeadersProvider
	canRefreshCalls atomic.Int64
}

func (p *canRefreshMethodProvider) CanRefresh() bool {
	p.canRefreshCalls.Add(1)
	return false
}

// testCreateStreamAuthRejection runs create against a server that rejects every
// create-stream request, with Unauthenticated and then PermissionDenied. It
// checks that creation fails after wantCreates requests with a permanent error
// that carries the code and does not contain secret.
func testCreateStreamAuthRejection(
	t *testing.T,
	wantCreates int64,
	secret string,
	create func(context.Context, *zerobus.SDK, ...zerobus.StreamOption) (*zerobus.Stream, error),
) {
	t.Helper()
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			srv := &echoServer{streamID: "stream-rejected", rejectCode: code}
			conn := dialEcho(t, srv)
			sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
			defer sdk.Close()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			st, err := create(ctx, sdk,
				zerobus.WithJSON(),
				zerobus.WithWaitForReady(),
				zerobus.WithRecoveryRetries(3),
				zerobus.WithRecoveryBackoff(time.Millisecond),
			)
			if err == nil {
				_ = st.Close()
				t.Fatal("stream creation succeeded, want the auth rejection")
			}
			if zerobus.Retryable(err) {
				t.Errorf("error %v is retryable, want permanent", err)
			}
			if got := status.Code(err); got != code {
				t.Errorf("status code = %v, want %v (error %v)", got, code, err)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("error %q echoes the token", err)
			}
			if got := srv.createCount.Load(); got != wantCreates {
				t.Errorf("create-stream attempts = %d, want %d", got, wantCreates)
			}
		})
	}
}

func TestFlushReportsTerminalFailureWithNoRecords(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-terminal"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	// An empty static provider fails every open, and disabling recovery makes the
	// stream terminal after the first attempt instead of retrying.
	st, err := sdk.CreateStreamWithProvider(context.Background(), "main.sales.orders",
		zerobus.NewStaticHeadersProvider(nil), zerobus.WithJSON(),
		zerobus.WithRecovery(zerobus.RecoveryDisabled))
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer st.Close()

	waitFor(t, st.IsClosed, "stream to fail terminally")

	// Nothing was ingested, so there is no watermark to wait for — but Flush is
	// where a failed background open is documented to surface, so it must not
	// report success.
	if err := st.Flush(); err == nil {
		t.Error("Flush on a terminally failed stream = nil, want the open failure")
	}
}

type streamContextKey struct{}

type contextProbeProvider struct {
	key       any
	started   chan struct{}
	release   chan struct{}
	values    chan any
	startOnce sync.Once
}

func newContextProbeProvider(key any) *contextProbeProvider {
	return &contextProbeProvider{
		key:     key,
		started: make(chan struct{}),
		release: make(chan struct{}),
		values:  make(chan any, 1),
	}
}

func (p *contextProbeProvider) GetHeaders(ctx context.Context, _ string) (map[string]string, error) {
	p.startOnce.Do(func() { close(p.started) })
	select {
	case p.values <- ctx.Value(p.key):
	default:
	}
	select {
	case <-p.release:
		return map[string]string{"authorization": "Bearer t"}, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (*contextProbeProvider) Invalidate(context.Context, string) {}

func TestCreateStreamAsyncPropagatesValuesButDetachesCancellation(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-async-context"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	key := streamContextKey{}
	provider := newContextProbeProvider(key)
	ctx, cancel := context.WithCancel(context.WithValue(context.Background(), key, "trace-value"))
	st, err := sdk.CreateStreamWithProvider(
		ctx, "main.sales.orders", provider, zerobus.WithJSON(),
	)
	if err != nil {
		cancel()
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	defer st.Close()

	select {
	case <-provider.started:
	case <-time.After(time.Second):
		cancel()
		t.Fatal("headers provider was not called")
	}
	cancel()
	close(provider.release)
	select {
	case got := <-provider.values:
		if got != "trace-value" {
			t.Fatalf("context value = %v, want trace-value", got)
		}
	case <-time.After(time.Second):
		t.Fatal("headers provider did not observe context value")
	}

	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("IngestRecordOffset after caller cancellation: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush after caller cancellation: %v", err)
	}
}

func TestCreateStreamWaitForReadyContextCancelsHeadersProvider(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-ready-context"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	key := streamContextKey{}
	provider := newContextProbeProvider(key)
	valueCtx := context.WithValue(context.Background(), key, "trace-value")
	ctx, cancel := context.WithTimeout(valueCtx, 25*time.Millisecond)
	defer cancel()
	st, err := sdk.CreateStreamWithProvider(
		ctx, "main.sales.orders", provider,
		zerobus.WithJSON(), zerobus.WithWaitForReady(),
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CreateStreamWithProvider error = %v, want DeadlineExceeded", err)
	}
	if st != nil {
		t.Fatalf("CreateStreamWithProvider returned stream on cancellation: %#v", st)
	}
	select {
	case got := <-provider.values:
		if got != "trace-value" {
			t.Fatalf("context value = %v, want trace-value", got)
		}
	case <-time.After(time.Second):
		t.Fatal("headers provider did not observe context value")
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Fatalf("SDK tracks %d streams after cancelled wait-ready create, want 0", n)
	}
}

func TestCreateStreamWaitForReadyContextCancelsHandshake(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-ready-handshake", noReady: true})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
	defer cancel()
	st, err := sdk.CreateStreamWithProvider(
		ctx,
		"main.sales.orders",
		zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"}),
		zerobus.WithJSON(),
		zerobus.WithWaitForReady(),
	)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("CreateStreamWithProvider error = %v, want DeadlineExceeded", err)
	}
	if st != nil {
		t.Fatalf("CreateStreamWithProvider returned stream on cancellation: %#v", st)
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Fatalf("SDK tracks %d streams after cancelled handshake, want 0", n)
	}
}

func TestCreateStreamWithProviderWaitForReadySucceeds(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-ready"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	st, err := sdk.CreateStreamWithProvider(
		ctx, "main.sales.orders", provider, zerobus.WithJSON(), zerobus.WithWaitForReady(),
	)
	if err != nil {
		cancel()
		t.Fatalf("CreateStreamWithProvider(WithWaitForReady): %v", err)
	}
	defer st.Close()
	if got := st.ServerID(); got == "" {
		cancel()
		t.Fatal("ServerID is empty after wait-ready create")
	}
	cancel()
	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("IngestRecordOffset after creation-context cancellation: %v", err)
	}
	if err := st.Flush(); err != nil {
		t.Fatalf("Flush after creation-context cancellation: %v", err)
	}
}

func TestCreateStreamWithProviderWaitForReadyFailsFastOnOpenError(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-ready-fail"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()

	// Missing auth headers makes open fail terminally; wait-ready mode surfaces
	// it from CreateStreamWithProvider rather than deferring to Flush.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	st, err := sdk.CreateStreamWithProvider(
		ctx,
		"main.sales.orders",
		zerobus.NewStaticHeadersProvider(nil),
		zerobus.WithJSON(),
		zerobus.WithRecovery(zerobus.RecoveryDisabled),
		zerobus.WithWaitForReady(),
	)
	if err == nil {
		if st != nil {
			_ = st.Close()
		}
		t.Fatal("CreateStreamWithProvider succeeded, want wait-ready open failure")
	}
	if st != nil {
		t.Fatalf("CreateStreamWithProvider returned stream on failure: %#v", st)
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Fatalf("SDK tracks %d streams after failed wait-ready create, want 0", n)
	}
}

func TestSDKCloseTerminatesOpenStreams(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-sdk-close"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	st, err := sdk.CreateStreamWithProvider(
		context.Background(), "main.sales.orders", provider, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if _, err := st.IngestRecordOffset([]byte(`{"id":1}`)); err != nil {
		t.Fatalf("IngestRecordOffset: %v", err)
	}

	if err := sdk.Close(); err != nil {
		t.Fatalf("SDK.Close: %v", err)
	}
	if !st.IsClosed() {
		t.Error("stream still open after SDK.Close")
	}
	if err := sdk.Close(); err != nil {
		t.Errorf("second SDK.Close: %v, want nil (idempotent)", err)
	}
	if _, err := sdk.CreateStreamWithProvider(
		context.Background(), "main.sales.orders", provider, zerobus.WithJSON()); err == nil {
		t.Error("CreateStreamWithProvider succeeded on a closed SDK")
	}
}

func TestStreamCloseDeregistersFromSDK(t *testing.T) {
	conn := dialEcho(t, &echoServer{streamID: "stream-deregister"})
	sdk := zerobus.NewWithConn(conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
	defer sdk.Close()
	provider := zerobus.NewStaticHeadersProvider(map[string]string{"authorization": "Bearer t"})

	st, err := sdk.CreateStreamWithProvider(
		context.Background(), "main.sales.orders", provider, zerobus.WithJSON())
	if err != nil {
		t.Fatalf("CreateStreamWithProvider: %v", err)
	}
	if n := sdk.OpenStreamCount(); n != 1 {
		t.Fatalf("SDK tracks %d streams, want 1 after CreateStream", n)
	}
	if err := st.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if n := sdk.OpenStreamCount(); n != 0 {
		t.Errorf("SDK tracks %d streams, want 0 after Stream.Close", n)
	}
}

func TestIngestContextCancelsBackpressure(t *testing.T) {
	tests := []struct {
		name   string
		ingest func(*zerobus.Stream, context.Context) error
	}{
		{
			name: "record",
			ingest: func(st *zerobus.Stream, ctx context.Context) error {
				_, err := st.IngestJSONOffsetContext(ctx, []byte(`{"id":2}`))
				return err
			},
		},
		{
			name: "batch",
			ingest: func(st *zerobus.Stream, ctx context.Context) error {
				_, err := st.IngestJSONRecordsOffsetContext(ctx, [][]byte{[]byte(`{"id":2}`)})
				return err
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conn := dialEcho(t, &echoServer{streamID: "stream-backpressure", noAcks: true})
			sdk := zerobus.NewWithConn(
				conn, "https://ws.zerobus.databricks.com", "https://ws.databricks.com")
			t.Cleanup(func() { _ = sdk.Close() })
			provider := zerobus.NewStaticHeadersProvider(
				map[string]string{"authorization": "Bearer t"})

			st, err := sdk.CreateStreamWithProvider(
				context.Background(), "main.sales.orders", provider,
				zerobus.WithJSON(), zerobus.WithMaxInflight(1),
			)
			if err != nil {
				t.Fatalf("CreateStreamWithProvider: %v", err)
			}
			if _, err := st.IngestJSONOffset([]byte(`{"id":1}`)); err != nil {
				t.Fatalf("first IngestJSONOffset: %v", err)
			}

			ctx, cancel := context.WithTimeout(context.Background(), 25*time.Millisecond)
			defer cancel()
			err = tc.ingest(st, ctx)
			if !errors.Is(err, context.DeadlineExceeded) {
				t.Fatalf("context ingest error = %v, want DeadlineExceeded", err)
			}
		})
	}
}

// waitFor polls cond until it holds, failing the test if it never does.
func waitFor(t *testing.T, cond func() bool, what string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestFetchProtoDescriptorFromUCPublicFlow(t *testing.T) {
	uc := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.URL.Path == "/oidc/v1/token":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"access_token": "abc",
				"expires_in":   300,
			})
		case strings.HasPrefix(r.URL.Path, "/api/2.1/unity-catalog/tables/"):
			if got := r.Header.Get("Authorization"); got != "Bearer abc" {
				http.Error(w, "missing schema authorization", http.StatusUnauthorized)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"name":         "orders",
				"catalog_name": "main",
				"schema_name":  "sales",
				"columns": []map[string]any{
					{
						"name":      "id",
						"type_name": "LONG",
						"nullable":  false,
						"position":  0,
					},
					{
						"name":      "note",
						"type_name": "STRING",
						"nullable":  true,
						"position":  1,
					},
					{
						"name":      "payload",
						"type_name": "STRUCT",
						"type_json": `{"type":"struct","fields":[` +
							`{"name":"name","type":"string","nullable":false},` +
							`{"name":"tags","type":{"type":"array","elementType":"long","containsNull":false},"nullable":false},` +
							`{"name":"attributes","type":{"type":"map","keyType":"string","valueType":"integer","valueContainsNull":false},"nullable":false}` +
							`]}`,
						"nullable": true,
						"position": 2,
					},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer uc.Close()

	creates := make(chan *zerobuspb.CreateIngestStreamRequest, 1)
	ingests := make(chan *zerobuspb.EphemeralStreamRequest, 2)
	conn := dialEcho(t, &echoServer{
		streamID: "dynamic-stream",
		creates:  creates,
		ingests:  ingests,
	})
	sdk := zerobus.NewWithConn(
		conn,
		"https://ws.zerobus.databricks.com",
		uc.URL,
		zerobus.WithHTTPClient(uc.Client()),
	)
	t.Cleanup(func() { _ = sdk.Close() })

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	descriptorBytes, err := sdk.FetchProtoDescriptorFromUC(
		ctx,
		"main.sales.orders",
		"id",
		"secret",
	)
	if err != nil {
		t.Fatalf("FetchProtoDescriptorFromUC() error = %v", err)
	}
	dynamic, err := sdk.CreateStream(
		ctx,
		"main.sales.orders",
		"id",
		"secret",
		zerobus.WithProto(descriptorBytes),
		zerobus.WithWaitForReady(),
		zerobus.WithMaxPayloadBytes(256),
	)
	if err != nil {
		t.Fatalf("CreateStream() error = %v", err)
	}
	defer dynamic.Close()

	if _, err := dynamic.IngestJSONOffset(
		[]byte(`{"payload":{"name":"missing id"}}`),
	); err == nil {
		t.Fatal("missing required id was accepted")
	}
	if got := len(ingests); got != 0 {
		t.Fatalf("failed dynamic record queued %d requests, want 0", got)
	}
	if _, err := dynamic.IngestJSONOffset(
		[]byte(`{"id":"1","payload":{}}`),
	); err == nil {
		t.Fatal("missing nested required payload.name was accepted")
	}
	if got := len(ingests); got != 0 {
		t.Fatalf("failed nested dynamic record queued %d requests, want 0", got)
	}
	singleRecord := `{"id":"1","payload":{"name":"first","tags":["10","20"],"attributes":{"a":7}}}` +
		strings.Repeat(" ", 512)
	if len(singleRecord) <= 256 {
		t.Fatalf("test JSON size = %d, want above MaxPayloadBytes", len(singleRecord))
	}
	if _, err := dynamic.IngestJSONOffset([]byte(singleRecord)); err != nil {
		t.Fatalf("IngestJSONOffset() error = %v", err)
	}
	if _, err := dynamic.IngestJSONRecordsOffset([][]byte{
		[]byte(`{"id":"2","payload":{"name":"second","tags":[],"attributes":{}}}`),
		[]byte(`{"id":"3","payload":{"name":"third","tags":["30"],"attributes":{"b":9}}}`),
	}); err != nil {
		t.Fatalf("IngestJSONRecordsOffset() error = %v", err)
	}
	if err := dynamic.Flush(); err != nil {
		t.Fatalf("Flush() error = %v", err)
	}

	create := <-creates
	if create.GetRecordType() != zerobuspb.RecordType_PROTO {
		t.Fatalf("record type = %v, want PROTO", create.GetRecordType())
	}
	if len(create.GetDescriptorProto()) == 0 {
		t.Fatal("dynamic create request has empty descriptor")
	}
	var descriptor descriptorpb.DescriptorProto
	if err := proto.Unmarshal(create.GetDescriptorProto(), &descriptor); err != nil {
		t.Fatalf("unmarshal dynamic descriptor: %v", err)
	}
	file, err := protodesc.NewFile(&descriptorpb.FileDescriptorProto{
		Name:        proto.String("dynamic_test.proto"),
		Syntax:      proto.String("proto2"),
		MessageType: []*descriptorpb.DescriptorProto{&descriptor},
	}, nil)
	if err != nil {
		t.Fatalf("resolve dynamic descriptor: %v", err)
	}
	messageDescriptor := file.Messages().Get(0)
	single := <-ingests
	singleBytes := single.GetIngestRecord().GetProtoEncodedRecord()
	if len(singleBytes) == 0 {
		t.Fatal("single dynamic record was not encoded as protobuf")
	}
	decoded := dynamicpb.NewMessage(messageDescriptor)
	if err := proto.Unmarshal(singleBytes, decoded); err != nil {
		t.Fatalf("decode dynamic record: %v", err)
	}
	if got := decoded.Get(messageDescriptor.Fields().ByName("id")).Int(); got != 1 {
		t.Fatalf("decoded id = %d, want 1", got)
	}
	if decoded.Has(messageDescriptor.Fields().ByName("note")) {
		t.Fatal("omitted nullable note is present")
	}
	payloadField := messageDescriptor.Fields().ByName("payload")
	payload := decoded.Get(payloadField).Message()
	payloadDescriptor := payloadField.Message()
	if got := payload.Get(payloadDescriptor.Fields().ByName("name")).String(); got != "first" {
		t.Fatalf("decoded payload.name = %q, want first", got)
	}
	tags := payload.Get(payloadDescriptor.Fields().ByName("tags")).List()
	if tags.Len() != 2 || tags.Get(0).Int() != 10 || tags.Get(1).Int() != 20 {
		t.Fatalf("decoded tags = %v, want [10 20]", tags)
	}
	attributes := payload.Get(payloadDescriptor.Fields().ByName("attributes")).Map()
	if got := attributes.Get(protoreflect.ValueOfString("a").MapKey()).Int(); got != 7 {
		t.Fatalf("decoded attributes[a] = %d, want 7", got)
	}
	batch := <-ingests
	if got := len(batch.GetIngestRecordBatch().GetProtoEncodedBatch().GetRecords()); got != 2 {
		t.Fatalf("dynamic batch records = %d, want 2", got)
	}
}
