package zerobus

import (
	"net/http"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// Test-only accessors for unexported helpers and injection points.

// GRPCTarget exposes grpcTarget for endpoint-normalization tests.
func GRPCTarget(endpoint string) (string, error) { return grpcTarget(endpoint) }

// SetDefaultHTTPClient makes New use newClient when WithHTTPClient is not set,
// until the test ends.
func SetDefaultHTTPClient(t interface{ Cleanup(func()) }, newClient func(time.Duration) *http.Client) {
	previous := defaultHTTPClient
	defaultHTTPClient = newClient
	t.Cleanup(func() { defaultHTTPClient = previous })
}

// HTTPTransport returns the transport of the HTTP client that s uses for OAuth
// and schema requests.
func HTTPTransport(s *SDK) http.RoundTripper { return s.httpClient.Transport }

// UserAgentPrefix exposes userAgentPrefix for exact user-agent assertions.
const UserAgentPrefix = userAgentPrefix

// UserAgent applies opts to the default SDK config and returns the user-agent
// value New would send, or the error New would return for it.
func UserAgent(opts ...Option) (string, error) {
	cfg := defaultSDKConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return userAgent(cfg)
}

// NewWithConn builds an SDK around an already-dialed transport connection,
// bypassing New's dialing so tests can point the SDK at an in-memory server.
func NewWithConn(conn *transport.Conn, zerobusEndpoint, ucEndpoint string, opts ...Option) *SDK {
	var cfg sdkConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	return newSDK(conn, zerobusEndpoint, ucEndpoint, cfg)
}

// NewWithDial lets connection-mode tests use a local gRPC server while
// exercising the SDK and Stream APIs.
func NewWithDial(dial func() (*transport.Conn, error), zerobusEndpoint, ucEndpoint string, opts ...Option) (*SDK, error) {
	cfg := defaultSDKConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	var conn *transport.Conn
	if !cfg.connectionPerStream {
		var err error
		conn, err = dial()
		if err != nil {
			return nil, err
		}
	}
	sdk := newSDK(conn, zerobusEndpoint, ucEndpoint, cfg)
	sdk.dialConn = dial
	sdk.dialUnaryConn = dial
	return sdk, nil
}

// OpenStreamCount reports how many streams the SDK still tracks for Close, so
// tests can assert that Stream.Close deregisters itself.
func (s *SDK) OpenStreamCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.streams)
}

// ResolveStreamConfig applies the given options and returns the resolved record
// type, descriptor, and a subset of the core config for assertion.
func ResolveStreamConfig(opts ...StreamOption) (recordType int32, descriptor []byte, maxInflight int, recovery RecoverySetting, waitReady bool) {
	sc := defaultStreamConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}
	return int32(sc.recordType), sc.descriptor, sc.cfg.MaxInflight, sc.cfg.Recovery, sc.waitReady
}

// ResolveStreamTuning returns recovery and batch tuning from options.
func ResolveStreamTuning(opts ...StreamOption) (
	recoveryTimeout, recoveryBackoff, lackOfAckTimeout time.Duration,
	maxBatchRecords int,
	streamPausedMaxWait *time.Duration,
) {
	sc := defaultStreamConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}
	return sc.cfg.RecoveryTimeout, sc.cfg.RecoveryBackoff, sc.cfg.LackOfAckTimeout,
		sc.cfg.MaxBatchRecords, sc.cfg.StreamPausedMaxWait
}

// ResolveCreateRetries applies the given options and returns the resolved
// first-open retry setting: nil when unset.
func ResolveCreateRetries(opts ...StreamOption) *int {
	sc := defaultStreamConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}
	return sc.cfg.CreateRetries
}

// BuildUnaryBody exposes buildUnaryBody for body-building tests.
func BuildUnaryBody(records [][]byte, maxPayloadBytes int) ([]byte, error) {
	return buildUnaryBody(records, maxPayloadBytes)
}

// ResolveUnaryConfig returns the retry and size settings from options.
func ResolveUnaryConfig(opts ...UnaryOption) (retries int, backoff, attemptTimeout time.Duration, maxPayloadBytes int) {
	c := resolveUnaryConfig(opts)
	return c.retries, c.backoff, c.attemptTimeout, c.maxPayloadBytes
}
