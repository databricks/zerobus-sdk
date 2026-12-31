package zerobus

import (
	"crypto/tls"
	"net/http"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// Option configures a SDK created with New.
type Option func(*sdkConfig)

type sdkConfig struct {
	applicationName           string
	producerID                string
	tlsConfig                 *tls.Config
	tlsSources                tlsSources
	httpClient                *http.Client
	ownsHTTPClient            bool
	dynamicSchemaFetchTimeout time.Duration
	connectionPerStream       bool
	// insecureForTesting disables TLS on the data-plane connection. TESTING ONLY.
	insecureForTesting bool
}

func defaultSDKConfig() sdkConfig {
	return sdkConfig{connectionPerStream: true}
}

// WithApplicationName appends a caller-supplied identifier such as "my-app/1.0"
// to the gRPC user-agent header. Leading and trailing whitespace is trimmed and
// blank names are ignored. Names must be valid ASCII user-agent values; invalid
// UTF-8, control characters, and DEL cause New to fail. The SDK's part of the
// value is "zerobus-sdk-go-purego/<version>[ producer/<id>][ <name>]"; grpc-go
// adds its own token after it.
func WithApplicationName(name string) Option {
	return func(c *sdkConfig) { c.applicationName = name }
}

// WithProducerID sets a producer id: the name of the application or component
// that writes the data. Unlike WithApplicationName, which names the client
// software and its version (for example "my-app/1.0"), the producer id is a
// stable name for the writer, with no version. The SDK sends it as a
// producer/<id> token in the gRPC user-agent header, right after the SDK
// prefix. The SDK's part of the value is
// "zerobus-sdk-go-purego/<version>[ producer/<id>][ <name>]"; grpc-go adds its
// own token after it.
//
// Leading and trailing whitespace is trimmed; a blank id means no producer id,
// and the last WithProducerID wins. After trimming, the id must be at most 128
// bytes, and each byte must be an ASCII letter or digit or one of
// !#$%&'*+-.^_`|~/; otherwise New returns a non-retryable error.
//
// A user-agent value returned by a HeadersProvider is not sent.
func WithProducerID(id string) Option {
	return func(c *sdkConfig) { c.producerID = id }
}

// WithTLSConfig replaces the default system-root TLS configuration. It applies
// to the gRPC connection only. If you use it with TLS helpers, the last call
// between WithTLSConfig and a helper wins: WithTLSConfig clears earlier helpers,
// and a helper after WithTLSConfig discards that config. Each CA helper adds its
// certificates to the same CA pool. A later client-identity helper replaces the
// earlier identity.
func WithTLSConfig(tc *tls.Config) Option {
	return func(c *sdkConfig) {
		c.tlsConfig = tc
		c.tlsSources = tlsSources{}
	}
}

// WithCACertificatePEM adds CA certificates in PEM format. The SDK uses them for
// gRPC and SDK-managed HTTP requests, in addition to the system roots. The data
// may hold several certificates and other PEM blocks, such as private keys,
// which are skipped; it must hold at least one certificate.
func WithCACertificatePEM(pem []byte) Option {
	data := append([]byte(nil), pem...)
	return func(c *sdkConfig) {
		c.tlsConfig = nil
		c.tlsSources.ca = append(c.tlsSources.ca, pemBytes("WithCACertificatePEM", data))
	}
}

// WithCACertificateFile adds CA certificates from a PEM file, read as
// WithCACertificatePEM reads its data. It applies to gRPC and SDK-managed HTTP
// requests. Use an absolute path.
//
// The SDK reads the file before each stream open, stream recovery and unary
// attempt; if it changed, that attempt uses a new gRPC connection. A gRPC
// connection uses the bytes read before its dial, also when grpc-go reconnects
// it, so a connection dialed with a usable file keeps working. After New, a
// missing or bad file fails a gRPC connection dialed while the file cannot be
// used, and each SDK-managed HTTP connection. See the TLS section of the
// README.
func WithCACertificateFile(path string) Option {
	return func(c *sdkConfig) {
		c.tlsConfig = nil
		c.tlsSources.ca = append(c.tlsSources.ca, pemFile("WithCACertificateFile", path))
	}
}

// WithClientIdentityPEM sets a client certificate chain and private key for
// mutual TLS. Both arguments must contain PEM data. Each may hold extra PEM
// blocks, as a combined file does. The SDK uses them for gRPC and SDK-managed
// HTTP requests.
func WithClientIdentityPEM(certPEM, keyPEM []byte) Option {
	certData := append([]byte(nil), certPEM...)
	keyData := append([]byte(nil), keyPEM...)
	return func(c *sdkConfig) {
		c.tlsConfig = nil
		c.tlsSources.identity = &clientIdentitySource{
			option: "WithClientIdentityPEM",
			cert:   pemBytes("WithClientIdentityPEM", certData),
			key:    pemBytes("WithClientIdentityPEM", keyData),
		}
	}
}

// WithClientIdentityFiles sets a client certificate chain and private key
// from PEM files. Both paths may name the same file when it holds both. It
// applies to gRPC and SDK-managed HTTP requests. Use absolute paths.
//
// The SDK reads the files before each stream open, stream recovery and unary
// attempt; if they changed, that attempt uses a new gRPC connection. A gRPC
// connection uses the bytes read before its dial, also when grpc-go reconnects
// it, so a connection dialed with usable files keeps working. After New, a
// missing or bad file fails a gRPC connection dialed while the files cannot be
// used, and each SDK-managed HTTP connection. See the TLS section of the
// README.
func WithClientIdentityFiles(certPath, keyPath string) Option {
	return func(c *sdkConfig) {
		c.tlsConfig = nil
		c.tlsSources.identity = &clientIdentitySource{
			option: "WithClientIdentityFiles",
			cert:   pemFile("WithClientIdentityFiles", certPath),
			key:    pemFile("WithClientIdentityFiles", keyPath),
		}
	}
}

// WithProtoDescriptorFetchTimeout sets the timeout used by
// FetchProtoDescriptorFromUC for Unity Catalog schema requests.
// A non-positive value keeps the default.
func WithProtoDescriptorFetchTimeout(d time.Duration) Option {
	return func(c *sdkConfig) { c.dynamicSchemaFetchTimeout = d }
}

// WithHTTPClient overrides the HTTP client used for OAuth and Unity Catalog
// schema requests. A supplied client keeps its own TLS settings, and the SDK
// does not modify it. A nil client is ignored.
func WithHTTPClient(client *http.Client) Option {
	return func(c *sdkConfig) {
		if client != nil {
			c.httpClient = client
		}
	}
}

// WithConnectionPerStream controls whether each ingestion stream receives a
// dedicated gRPC connection. This is enabled by default. Pass false to
// multiplex all streams from the SDK over one shared connection.
func WithConnectionPerStream(enabled bool) Option {
	return func(c *sdkConfig) { c.connectionPerStream = enabled }
}

// RecoverySetting controls whether a stream reconnects, or a unary call is
// retried, after a recoverable failure. Its zero value enables recovery.
type RecoverySetting = stream.RecoverySetting

const (
	// RecoveryEnabled reconnects a stream, or retries a unary call, on
	// recoverable failures. It is the zero value.
	RecoveryEnabled = stream.RecoveryEnabled
	// RecoveryDisabled fails the stream, or the unary call, on the first error
	// without reconnecting or retrying. With an explicit WithCreateRetries(n > 0),
	// a failed first stream open is still retried up to n times; see WithRecovery.
	RecoveryDisabled = stream.RecoveryDisabled
)

// AckCallback receives asynchronous per-offset acknowledgement and error
// notifications. Register one with WithAckCallback as an alternative to blocking
// on Flush or WaitForOffset. Callbacks run on a dedicated worker, so
// implementations should return promptly to avoid delaying later notifications.
// Stream methods, including Close, may be called from a callback.
type AckCallback = stream.AckCallback

// StreamOption configures a stream created with CreateStream,
// CreateStreamWithPersonalAccessToken (zerobus_pat build tag), or
// CreateStreamWithProvider. Record type, recovery behavior, buffering limits,
// and the ack callback are all set through these options; unset options take
// their defaults.
type StreamOption func(*streamConfig)

type streamConfig struct {
	recordType zerobuspb.RecordType
	descriptor []byte
	callback   AckCallback
	waitReady  bool
	cfg        stream.Config
}

func defaultStreamConfig() streamConfig {
	return streamConfig{
		recordType: zerobuspb.RecordType_PROTO,
		cfg:        stream.DefaultConfig(),
	}
}

// WithJSON selects JSON record encoding.
func WithJSON() StreamOption {
	return func(c *streamConfig) {
		c.recordType = zerobuspb.RecordType_JSON
		c.descriptor = nil
	}
}

// WithProto selects Protocol Buffer record encoding. descriptorProto must be a
// serialized DescriptorProto; stream creation rejects bytes that do not parse as
// one with a non-retryable error, before it connects.
func WithProto(descriptorProto []byte) StreamOption {
	return func(c *streamConfig) {
		c.recordType = zerobuspb.RecordType_PROTO
		c.descriptor = descriptorProto
	}
}

// WithAckCallback registers a callback for asynchronous ack/error notification.
// It is an alternative to blocking on Flush or WaitForOffset; both may be used
// together.
func WithAckCallback(cb AckCallback) StreamOption {
	return func(c *streamConfig) { c.callback = cb }
}

// WithWaitForReady makes CreateStream, CreateStreamWithPersonalAccessToken
// (zerobus_pat build tag), or CreateStreamWithProvider wait for the first
// stream open to succeed (or fail terminally) before returning. The creation
// context directly bounds token resolution, handshake, retry backoff, and every
// attempt before first-open succeeds. Its cancellation is detached after
// success, so it does not own the live stream.
//
// Without this option, stream open remains asynchronous: context values
// propagate to the stream, but cancellation and deadlines are detached because
// first-open outlives the CreateStream call. Failures surface on the first
// Flush, WaitForOffset, or ack callback.
func WithWaitForReady() StreamOption {
	return func(c *streamConfig) { c.waitReady = true }
}

// WithRecovery sets whether the stream reconnects after a recoverable failure.
// Recovery is enabled by default. Recovery governs reconnects after a stream
// was established and, when WithCreateRetries is not set, the retries of the
// first open: with recovery disabled and no explicit WithCreateRetries, a
// failed first open is not retried. Use WithWaitForReady to report that failure
// from CreateStream; otherwise it surfaces asynchronously.
func WithRecovery(r RecoverySetting) StreamOption {
	return func(c *streamConfig) { c.cfg.Recovery = r }
}

// WithMaxInflight caps the number of unacknowledged ingest calls buffered before
// IngestRecordOffset / IngestRecordsOffset block for backpressure. One call
// occupies one slot regardless of how many records it carries. A non-positive
// value keeps the default.
func WithMaxInflight(n int) StreamOption {
	return func(c *streamConfig) { c.cfg.MaxInflight = n }
}

// WithMaxBufferedPayloadBytes caps the estimated encoded memory retained by
// queued and in-flight payloads. Whichever of this and WithMaxInflight binds
// first applies backpressure. A non-positive value keeps the default.
func WithMaxBufferedPayloadBytes(n int64) StreamOption {
	return func(c *streamConfig) { c.cfg.MaxBufferedPayloadBytes = n }
}

// WithRecoveryRetries limits consecutive reconnect failures before the stream
// gives up. Once an established stream is lost, recovery makes up to n+1
// reconnect attempts, as the Rust core and the SDKs built on it do. When
// WithCreateRetries is not set, a retryable first-open failure is also retried
// up to n times (with recovery enabled). A non-positive value keeps the default (4).
func WithRecoveryRetries(n int) StreamOption {
	return func(c *streamConfig) { c.cfg.RecoveryRetries = n }
}

// WithCreateRetries sets the maximum retries for a retryable first-open failure,
// independently of WithRecoveryRetries and of whether recovery is enabled.
// "First open" covers every attempt until a stream is established for the first
// time. Reconnect retry counts still come from WithRecovery and
// WithRecoveryRetries. The one difference: when this option is set, failed
// first-open attempts do not count against the reconnect budget of a stream
// that pauses right after opening (as in the Rust core); when it is unset, they
// do — the earlier accounting, kept so unset behavior stays unchanged.
//
// When the option is not used, the first open follows the recovery setting:
// WithRecoveryRetries retries when recovery is enabled, none when it is
// disabled. Passing 0 disables first-open retries: a retryable failure ends the
// first-open process after one attempt. A negative value clears any earlier
// WithCreateRetries setting, restoring the unset behavior. The one-shot
// credential refresh on an initial auth rejection follows this budget too: it
// is available only while a first-open retry remains. The built-in PAT provider
// cannot refresh, so its auth rejections are never retried.
//
// Each retry waits as WithRecoveryBackoff sets: between the base and twice it,
// or between a longer server RetryInfo delay and twice that. Each attempt is
// bounded by WithRecoveryTimeout. Both apply with recovery disabled too. With
// the defaults, a retry waits 2 to 4 s and an attempt can run for up to 15 s.
//
// With WithWaitForReady, CreateStream returns a terminal first-open error.
// Otherwise first-open runs asynchronously; after a failure it can surface on
// an ingest call, Flush, or WaitForOffset, or via the ack callback for queued
// records.
func WithCreateRetries(n int) StreamOption {
	return func(c *streamConfig) {
		if n < 0 {
			c.cfg.CreateRetries = nil
			return
		}
		c.cfg.CreateRetries = &n
	}
}

// WithRecoveryTimeout bounds each stream-open attempt during recovery. A
// non-positive value keeps the default (15 seconds).
func WithRecoveryTimeout(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.cfg.RecoveryTimeout = d }
}

// WithRecoveryBackoff sets the base delay between consecutive recovery
// attempts. The SDK waits at least this long before retrying, plus a random
// jitter of up to the same amount, which spreads out retries from streams that
// fail at the same time. With the default, each retry waits 2–4s. If the server
// sends a RetryInfo delay with a ResourceExhausted rejection, the wait is at
// least that delay. A non-positive value keeps the default (2 seconds).
func WithRecoveryBackoff(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.cfg.RecoveryBackoff = d }
}

// WithLackOfAckTimeout bounds how long records may remain in flight without an
// acknowledgement before recovery starts. A non-positive value keeps the
// default (60 seconds).
func WithLackOfAckTimeout(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.cfg.LackOfAckTimeout = d }
}

// WithFlushTimeout sets the upper bound on how long Flush and WaitForOffset wait
// for acknowledgement. A caller context may shorten this budget but cannot
// extend it. A non-positive value keeps the default (5 minutes).
func WithFlushTimeout(d time.Duration) StreamOption {
	return func(c *streamConfig) { c.cfg.FlushTimeout = d }
}

// WithMaxPayloadBytes caps the encoded size of a single ingest request. A
// non-positive value keeps the default (just under the 10 MiB service limit).
func WithMaxPayloadBytes(n int) StreamOption {
	return func(c *streamConfig) { c.cfg.MaxPayloadBytes = n }
}

// WithMaxBatchRecords caps the number of records accepted by one
// IngestRecordsOffset call. A non-positive value keeps the default (100,000).
func WithMaxBatchRecords(n int) StreamOption {
	return func(c *streamConfig) { c.cfg.MaxBatchRecords = n }
}

// WithStreamPausedMaxWait caps how long the client honors a server-requested
// pause before reconnecting. If omitted, the full server-requested duration is
// honored. Passing zero reconnects immediately; a positive duration waits for
// the shorter of that duration and the server request.
func WithStreamPausedMaxWait(d time.Duration) StreamOption {
	return func(c *streamConfig) {
		c.cfg.StreamPausedMaxWait = &d
	}
}
