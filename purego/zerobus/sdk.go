// Package zerobus is a pure-Go client for Zerobus ingestion. Create an SDK with
// New, then a stream with CreateStream or a unary client with NewUnaryClient.
package zerobus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/descriptorpb"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/dynamicproto"
	"github.com/databricks/zerobus-sdk/purego/internal/proxy"
	"github.com/databricks/zerobus-sdk/purego/internal/schema"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/transport"
	"github.com/databricks/zerobus-sdk/purego/internal/ucschema"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// version identifies this SDK in the gRPC user-agent header.
const version = "0.2.0"

// userAgentPrefix is sent on every request.
const userAgentPrefix = "zerobus-sdk-go-purego/" + version

// HeadersProvider supplies the gRPC authentication metadata for a stream or a
// unary call. Implement it to plug in custom authentication with
// CreateStreamWithProvider or NewUnaryClientWithProvider; the built-in OAuth
// path (CreateStream, NewUnaryClient) provides one for you.
// A user-agent value returned by a HeadersProvider is not sent. Values for
// keys ending in -bin (in any case) must use standard base64, padded or
// unpadded, with no surrounding spaces. The SDK decodes them before sending.
// Invalid base64 fails without retry.
//
// GetHeaders may block on token minting, but it must return when ctx is done:
// the SDK waits for it. A unary client calls it before every attempt, so cache
// credentials. A unary client retries an error that implements
// IsRetryable() bool if it returns true. It retries other errors unless they
// carry a terminal gRPC status or wrap a context error; it retries an attempt
// timeout. Invalidate is called after an auth rejection. It should drop cached
// credentials and return quickly.
//
// On a server auth rejection, the SDK calls Invalidate. On the first open it
// retries once so a refreshed credential can be sent, provided the first-open
// retry budget has a retry left. The built-in PAT provider is an exception:
// its credential cannot be refreshed, so an auth rejection is never retried.
type HeadersProvider = transport.HeadersProvider

// NewStaticHeadersProvider returns a HeadersProvider that returns the same fixed
// headers on every call. It is intended for tests or externally managed
// credentials; pair it with CreateStreamWithProvider or
// NewUnaryClientWithProvider.
func NewStaticHeadersProvider(headers map[string]string) HeadersProvider {
	return auth.NewStaticHeadersProvider(headers)
}

// SDK creates streams and unary clients and owns their connection state.
type SDK struct {
	zerobusEndpoint     string
	ucEndpoint          string
	conn                *transport.Conn
	connectionPerStream bool
	dialConn            func() (*transport.Conn, error)
	// dialUnaryConn dials the connection shared by unary clients. New sets it to
	// dialConn; tests may inject a separate dialer.
	dialUnaryConn func() (*transport.Conn, error)
	// unaryConn is shared by every unary client, dialed on first use and never
	// used by streams. Guarded by mu.
	unaryConn *transport.Conn
	// Shared OAuth token cache across streams and unary clients.
	tokenCache                *auth.SharedTokenCache
	httpClient                *http.Client
	dynamicSchemaFetchTimeout time.Duration

	// mu guards the open-stream set, unaryConn and the closed flag.
	mu     sync.Mutex
	closed bool
	// closeCtx is canceled by Close, to end unary attempts in flight and wake
	// calls waiting between attempts.
	closeCtx    context.Context
	signalClose context.CancelFunc
	// Open streams owned by this SDK.
	streams map[*Stream]struct{}
}

const defaultDynamicSchemaFetchTimeout = 10 * time.Second

// newSDK builds an SDK around an existing connection.
func newSDK(conn *transport.Conn, zerobusEndpoint, ucEndpoint string, cfg sdkConfig) *SDK {
	fetchTimeout := cfg.dynamicSchemaFetchTimeout
	if fetchTimeout <= 0 {
		fetchTimeout = defaultDynamicSchemaFetchTimeout
	}
	closeCtx, signalClose := context.WithCancel(context.Background())
	return &SDK{
		zerobusEndpoint:           strings.TrimSpace(zerobusEndpoint),
		ucEndpoint:                strings.TrimSpace(ucEndpoint),
		conn:                      conn,
		connectionPerStream:       cfg.connectionPerStream,
		tokenCache:                auth.NewSharedTokenCache(),
		httpClient:                cfg.httpClient,
		dynamicSchemaFetchTimeout: fetchTimeout,
		streams:                   make(map[*Stream]struct{}),
		closeCtx:                  closeCtx,
		signalClose:               signalClose,
	}
}

// New connects to the Zerobus service and returns an SDK.
//
// zerobusEndpoint is the Zerobus gRPC endpoint. ucEndpoint is the Databricks
// workspace URL used to mint OAuth tokens and fetch Unity Catalog schemas.
// OAuth streams and OAuth unary clients derive a workspace ID from the
// Zerobus host. Custom headers and streams created with
// CreateStreamWithPersonalAccessToken (zerobus_pat build tag) do not use it.
// The workspace URL may be empty for custom-header or PAT streams. OAuth and
// FetchProtoDescriptorFromUC need it. See the [connection URL table] for
// cloud-specific formats.
//
// New validates both endpoint shapes and returns a non-retryable error for
// invalid values. A port must be from 1 to 65535. A non-empty workspace URL
// must use https. The http scheme is allowed only for loopback hosts. The URL
// must not include userinfo, a query, or a fragment.
// These checks also apply to PAT and custom-header SDKs. Pass an https://
// workspace URL, or an empty string for PAT and custom-header SDKs. TLS uses
// host root CAs unless overridden by WithTLSConfig.
// Network dialing is lazy. It starts on the first stream open or unary call.
// Open streams send an HTTP/2 keepalive ping after 30 seconds without received
// traffic. They close the connection if no reply arrives within 10 seconds.
// By default each stream has a dedicated connection;
// WithConnectionPerStream(false) shares one.
//
// gRPC uses the proxy chosen when New runs. SDK-managed HTTP requests read the
// proxy environment variables again on each request, in gRPC's precedence
// order. A request on an open HTTP/2 connection reuses that connection and is
// not routed again. An HTTP client passed with WithHTTPClient keeps its proxy
// settings.
// See the README's Proxies and keepalive section and the top-level README's
// HTTP Proxy Support section.
//
// [connection URL table]: https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id
func New(zerobusEndpoint, ucEndpoint string, opts ...Option) (*SDK, error) {
	cfg := defaultSDKConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	target, err := grpcTarget(zerobusEndpoint)
	if err != nil {
		return nil, &Error{Op: "New", cause: err, retryable: false}
	}
	// DNS resolver targets have no URL host, so use the parsed target host for
	// proxy setup and pass it to OAuth providers when a stream is created.
	targetEndpoint := strings.TrimPrefix(target, "dns:///")
	authEndpoint := strings.Replace(targetEndpoint, "%25", "%", 1)
	if strings.TrimSpace(ucEndpoint) != "" {
		if err := auth.ValidateWorkspaceEndpoint(ucEndpoint); err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
	}

	ua, err := userAgent(cfg)
	if err != nil {
		return nil, &Error{Op: "New", cause: err, retryable: false}
	}
	if cfg.httpClient == nil {
		cfg.httpClient = defaultHTTPClient(30 * time.Second)
	}
	proxyHost, _, splitErr := net.SplitHostPort(authEndpoint)
	if splitErr != nil {
		proxyHost = authEndpoint
	}
	proxyURL, err := proxy.FromEnvironment(proxyHost)
	if err != nil {
		return nil, &Error{Op: "New", cause: err, retryable: false}
	}
	// Check the workspace proxy only when SDK-managed HTTP requests select it.
	// A WithHTTPClient client, or a replaced http.DefaultTransport that is not
	// an *http.Transport, keeps its own proxy settings.
	if proxy.SelectsProxy(cfg.httpClient) && strings.TrimSpace(ucEndpoint) != "" {
		workspaceURL, err := url.Parse(strings.TrimSpace(ucEndpoint))
		if err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
		if _, err := proxy.FromEnvironment(workspaceURL.Hostname()); err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
	}

	grpcOpts := []grpc.DialOption{grpc.WithUserAgent(ua)}
	if proxyURL == nil {
		// Do not let grpc-go apply a different set of proxy variables.
		grpcOpts = append(grpcOpts, grpc.WithNoProxy())
	} else {
		// The proxy must resolve the endpoint. A DNS resolver would resolve it
		// locally before the dialer can send CONNECT.
		target = "passthrough:///" + targetEndpoint
		grpcOpts = append(grpcOpts, grpc.WithContextDialer(proxy.Dialer(proxyURL)))
	}
	dialOpts := []transport.DialOption{
		transport.WithKeepalive(),
		transport.WithGRPCDialOptions(grpcOpts...),
	}
	if cfg.tlsConfig != nil {
		dialOpts = append(dialOpts, transport.WithTLSConfig(cfg.tlsConfig))
	}
	if cfg.insecureForTesting {
		// Testing only. Appended after the TLS credentials, so this option wins.
		dialOpts = append(dialOpts, transport.WithGRPCDialOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials())))
	}

	dialConn := func() (*transport.Conn, error) {
		return transport.Dial(target, dialOpts...)
	}
	var conn *transport.Conn
	if !cfg.connectionPerStream {
		conn, err = dialConn()
		if err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
	}
	sdk := newSDK(conn, authEndpoint, ucEndpoint, cfg)
	sdk.dialConn = dialConn
	sdk.dialUnaryConn = dialConn
	return sdk, nil
}

// Close terminates open streams and releases their connections, including the
// one shared by unary clients.
// It is idempotent. After Close, CreateStream, NewUnaryClient and IngestRecords
// with a non-empty batch fail, and an IngestRecords call in flight returns
// without a retry. Close does not wait for such a call, so its headers
// provider can still run briefly after Close returns.
func (s *SDK) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	s.signalClose()
	open := make([]*Stream, 0, len(s.streams))
	for st := range s.streams {
		open = append(open, st)
	}
	conn := s.conn
	unaryConn := s.unaryConn
	s.streams = nil
	s.conn = nil
	s.unaryConn = nil
	s.mu.Unlock()

	errs := make([]error, len(open)+2)
	// No stream uses the unary connection, so it need not wait for teardown.
	if unaryConn != nil {
		errs[len(open)+1] = unaryConn.Close()
	}
	var wg sync.WaitGroup
	for i, st := range open {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs[i] = st.terminate()
		}()
	}
	wg.Wait()
	// Close the shared connection after stream teardown.
	if conn != nil {
		errs[len(open)] = conn.Close()
	}
	return wrapErr("Close", errors.Join(errs...))
}

// CreateStream opens an OAuth-authenticated ingestion stream for tableName.
// By default it returns quickly and first-open runs in the background.
// Use WithWaitForReady to block until first-open succeeds or fails.
//
// It returns a non-retryable *Error before it connects if tableName is not
// catalog.schema.table (unquoted, three non-empty parts; no part can contain a
// dot) or the WithProto descriptor does not parse.
func (s *SDK) CreateStream(
	ctx context.Context,
	tableName, clientID, clientSecret string,
	opts ...StreamOption,
) (*Stream, error) {
	authOpts := []auth.OAuthOption{auth.WithSharedTokenCache(s.tokenCache)}
	if s.httpClient != nil {
		authOpts = append(authOpts, auth.WithHTTPClient(s.httpClient))
	}
	provider, err := auth.NewOAuthHeadersProvider(
		clientID, clientSecret, s.zerobusEndpoint, s.ucEndpoint,
		authOpts...,
	)
	if err != nil {
		return nil, &Error{Op: "CreateStream", cause: err, retryable: false}
	}
	return s.createStream(ctx, "CreateStream", tableName, provider, opts...)
}

// CreateStreamWithProvider opens a stream with a custom HeadersProvider.
//
// It returns a non-retryable *Error before it connects if provider is nil,
// tableName is not catalog.schema.table (unquoted, three non-empty parts; no
// part can contain a dot) or the WithProto descriptor does not parse.
func (s *SDK) CreateStreamWithProvider(
	ctx context.Context,
	tableName string,
	provider HeadersProvider,
	opts ...StreamOption,
) (*Stream, error) {
	if provider == nil {
		return nil, &Error{
			Op:        "CreateStreamWithProvider",
			cause:     fmt.Errorf("headers provider is required"),
			retryable: false,
		}
	}
	return s.createStream(ctx, "CreateStreamWithProvider", tableName, provider, opts...)
}

// FetchProtoDescriptorFromUC returns a protobuf descriptor built from a Unity
// Catalog table schema. Every call performs a fresh Unity Catalog request; the
// SDK does not cache the result. A dropped connection or interrupted response
// body is retryable.
func (s *SDK) FetchProtoDescriptorFromUC(
	ctx context.Context,
	tableName, clientID, clientSecret string,
) ([]byte, error) {
	if s.isClosed() {
		return nil, &Error{
			Op:        "FetchProtoDescriptorFromUC",
			cause:     fmt.Errorf("SDK is closed"),
			retryable: false,
		}
	}
	descBytes, err := s.fetchProtoDescriptor(
		ctx, tableName, clientID, clientSecret,
	)
	if err != nil {
		return nil, &Error{
			Op:        "FetchProtoDescriptorFromUC",
			cause:     err,
			retryable: dynamicSchemaErrorRetryable(err),
		}
	}
	return descBytes, nil
}

// ColumnsFromDescriptor returns the column names declared by a serialized
// protobuf descriptor, such as the bytes from FetchProtoDescriptorFromUC or
// WithProto. Only top-level fields are columns; the fields of a nested message
// belong to that column's value.
func ColumnsFromDescriptor(raw []byte) (map[string]struct{}, error) {
	columns, err := columnsFromDescriptor(raw)
	if err != nil {
		return nil, &Error{Op: "ColumnsFromDescriptor", cause: err, retryable: false}
	}
	return columns, nil
}

func (s *SDK) createStream(
	ctx context.Context,
	op, tableName string,
	provider HeadersProvider,
	opts ...StreamOption,
) (*Stream, error) {
	return s.createStreamConfigured(ctx, op, tableName, provider, streamConfigFromOptions(opts))
}

func streamConfigFromOptions(opts []StreamOption) streamConfig {
	sc := defaultStreamConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}
	return sc
}

func (s *SDK) createStreamConfigured(
	ctx context.Context,
	op, tableName string,
	provider HeadersProvider,
	sc streamConfig,
) (*Stream, error) {
	tableName = strings.TrimSpace(tableName)
	if err := validateStreamArgs(tableName, sc); err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}

	params := stream.StreamParams{
		TableName:       tableName,
		RecordType:      sc.recordType,
		DescriptorProto: sc.descriptor,
		HeadersProvider: provider,
	}
	openingCtx := context.WithoutCancel(ctx)
	if sc.waitReady {
		openingCtx = ctx
	}
	conn, dedicated, err := s.connectionForStream()
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	var coreConn io.Closer
	var core *stream.CoreStream[*zerobuspb.EphemeralStreamRequest, *zerobuspb.EphemeralStreamResponse]
	if dedicated {
		core, coreConn, err = stream.NewProtoJSONStreamWithDial(
			openingCtx, conn, s.dialConn, params, sc.cfg, sc.callback,
		)
	} else {
		core, err = stream.NewProtoJSONStream(openingCtx, conn, params, sc.cfg, sc.callback)
	}
	if err != nil {
		if dedicated {
			_ = conn.Close()
		}
		return nil, wrapErr(op, err)
	}
	st := &Stream{
		core:                    core,
		sdk:                     s,
		recordType:              sc.recordType,
		maxBatchRecords:         positiveOrDefault(sc.cfg.MaxBatchRecords, stream.DefaultMaxBatchRecords),
		maxBufferedPayloadBytes: positiveOrDefault64(sc.cfg.MaxBufferedPayloadBytes, stream.DefaultMaxBufferedPayloadBytes),
	}
	if dedicated {
		st.streamConn = coreConn
	}
	if sc.recordType == zerobuspb.RecordType_PROTO {
		st.jsonConverter, st.jsonConverterErr = dynamicproto.NewFromDescriptorProtoBytes(sc.descriptor)
		st.conversionGate = make(chan struct{}, 1)
	}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		// Stop the stream created before Close won the race.
		_ = st.terminate()
		return nil, &Error{Op: op, cause: fmt.Errorf("SDK is closed"), retryable: false}
	}
	s.streams[st] = struct{}{}
	s.mu.Unlock()

	if sc.waitReady {
		if err := st.core.WaitReady(ctx); err != nil {
			_ = st.terminate()
			s.forget(st)
			return nil, wrapErr(op, err)
		}
	}
	return st, nil
}

// connectionForStream gives a stream its own connection or the SDK's shared one.
func (s *SDK) connectionForStream() (*transport.Conn, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, false, fmt.Errorf("SDK is closed")
	}
	if !s.connectionPerStream {
		return s.conn, false, nil
	}
	if s.dialConn == nil {
		return nil, false, fmt.Errorf("connection dialer is unavailable")
	}
	conn, err := s.dialConn()
	return conn, true, err
}

// validateStreamArgs fails fast on invalid stream arguments. tableName must
// already be trimmed.
func validateStreamArgs(tableName string, sc streamConfig) error {
	if tableName == "" {
		return fmt.Errorf("table name is required")
	}
	// Token minting checks the same rule, but only after the open started, where a
	// failure is retried; a name that can never work fails here instead.
	if err := auth.ValidateTableName(tableName); err != nil {
		return err
	}
	if sc.recordType == zerobuspb.RecordType_PROTO {
		if len(sc.descriptor) == 0 {
			return fmt.Errorf("WithProto requires a non-empty descriptor proto")
		}
		// Bytes the server cannot read as a DescriptorProto would only fail after the
		// SDK connected.
		if err := proto.Unmarshal(sc.descriptor, &descriptorpb.DescriptorProto{}); err != nil {
			return fmt.Errorf("WithProto descriptor is not a valid DescriptorProto: %w", err)
		}
	}
	return nil
}

func (s *SDK) fetchProtoDescriptor(
	ctx context.Context,
	tableName, clientID, clientSecret string,
) ([]byte, error) {
	tableName = strings.TrimSpace(tableName)
	if tableName == "" {
		return nil, fmt.Errorf("table name is required")
	}
	if strings.TrimSpace(clientID) == "" {
		return nil, fmt.Errorf("clientID is required")
	}
	if strings.TrimSpace(clientSecret) == "" {
		return nil, fmt.Errorf("clientSecret is required")
	}

	fetcher, err := ucschema.New(ucschema.Config{
		WorkspaceEndpoint: s.ucEndpoint,
		ClientID:          clientID,
		ClientSecret:      clientSecret,
		HTTPClient:        s.httpClient,
		RequestTimeout:    s.dynamicSchemaFetchTimeout,
	})
	if err != nil {
		return nil, err
	}
	tableSchema, err := fetcher.FetchTableSchema(ctx, tableName)
	if err != nil {
		return nil, err
	}
	msgDescriptor, err := schema.DescriptorFromUCSchema(tableSchema)
	if err != nil {
		return nil, err
	}
	descBytes, err := proto.Marshal(msgDescriptor)
	if err != nil {
		return nil, fmt.Errorf("serialize descriptor: %w", err)
	}
	return descBytes, nil
}

func columnsFromDescriptor(raw []byte) (map[string]struct{}, error) {
	var descriptor descriptorpb.DescriptorProto
	if err := proto.Unmarshal(raw, &descriptor); err != nil {
		return nil, fmt.Errorf("parse descriptor: %w", err)
	}
	columns := make(map[string]struct{}, len(descriptor.GetField()))
	for _, field := range descriptor.GetField() {
		if name := field.GetName(); name != "" {
			columns[name] = struct{}{}
		}
	}
	if len(columns) == 0 {
		return nil, errors.New("table schema descriptor has no columns")
	}
	return columns, nil
}

func dynamicSchemaErrorRetryable(err error) bool {
	var classified interface{ IsRetryable() bool }
	return errors.As(err, &classified) && classified.IsRetryable()
}

func positiveOrDefault(value, fallback int) int {
	if value <= 0 {
		return fallback
	}
	return value
}

func positiveOrDefault64(value, fallback int64) int64 {
	if value <= 0 {
		return fallback
	}
	return value
}

// validateApplicationName enforces gRPC metadata character constraints.
func validateApplicationName(name string) error {
	if !utf8.ValidString(name) {
		return fmt.Errorf("application name must be valid UTF-8")
	}
	for i := 0; i < len(name); i++ {
		b := name[i]
		if b != '\t' && (b < 0x20 || b == 0x7f || b > 0x7e) {
			return fmt.Errorf("application name contains invalid user-agent characters")
		}
	}
	return nil
}

// userAgent validates the producer id and application name from cfg and
// returns the user-agent value the SDK sends.
func userAgent(cfg sdkConfig) (string, error) {
	name := strings.TrimSpace(cfg.applicationName)
	if err := validateApplicationName(name); err != nil {
		return "", err
	}
	producerID := strings.TrimSpace(cfg.producerID)
	if err := validateProducerID(producerID); err != nil {
		return "", err
	}
	ua := userAgentPrefix
	if producerID != "" {
		ua = ua + " producer/" + producerID
	}
	if name != "" {
		ua = ua + " " + name
	}
	return ua, nil
}

// maxProducerIDBytes is the maximum length of a producer id after trimming.
const maxProducerIDBytes = 128

// validateProducerID checks that id fits in one user-agent product token.
func validateProducerID(id string) error {
	if len(id) > maxProducerIDBytes {
		return fmt.Errorf("producer_id is %d bytes; the maximum is %d bytes", len(id), maxProducerIDBytes)
	}
	for i := 0; i < len(id); i++ {
		if !isProducerIDByte(id[i]) {
			return fmt.Errorf("producer_id contains the byte 0x%02x; only ASCII letters, digits and !#$%%&'*+-.^_`|~/ are allowed", id[i])
		}
	}
	return nil
}

func isProducerIDByte(b byte) bool {
	switch {
	case 'a' <= b && b <= 'z', 'A' <= b && b <= 'Z', '0' <= b && b <= '9':
		return true
	}
	return strings.IndexByte("!#$%&'*+-.^_`|~/", b) >= 0
}

// forget removes a closed stream from the SDK registry.
func (s *SDK) forget(st *Stream) {
	s.mu.Lock()
	delete(s.streams, st)
	s.mu.Unlock()
}

func (s *SDK) isClosed() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.closed
}

// defaultHTTPClient builds the HTTP client for SDK-managed requests when
// WithHTTPClient is not set. Tests replace it.
var defaultHTTPClient = proxy.DefaultHTTPClient

// grpcTarget converts endpoint input to a grpc.NewClient target.
func grpcTarget(endpoint string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "", fmt.Errorf("zerobusEndpoint is required")
	}
	lower := strings.ToLower(endpoint)
	if strings.HasPrefix(lower, "unix:") ||
		(strings.Contains(endpoint, "://") &&
			!strings.HasPrefix(lower, "https://") &&
			!strings.HasPrefix(lower, "dns:///")) {
		return "", fmt.Errorf("zerobusEndpoint must use an https:// URL or dns:/// target")
	}
	prefix := ""
	if strings.HasPrefix(lower, "dns:///") {
		prefix = "dns:///"
		endpoint = endpoint[len(prefix):]
	}
	if ip := net.ParseIP(strings.Trim(endpoint, "[]")); ip != nil {
		return prefix + net.JoinHostPort(ip.String(), "443"), nil
	}
	if !strings.HasPrefix(strings.ToLower(endpoint), "https://") {
		endpoint = "https://" + endpoint
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("zerobusEndpoint is not a valid URL: %w", err)
	}
	host := u.Hostname()
	if host == "" {
		return "", fmt.Errorf("zerobusEndpoint has no host: %q", endpoint)
	}
	if u.User != nil || (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return "", fmt.Errorf("zerobusEndpoint must contain only a host and port")
	}
	if !proxy.ValidHost(u.Host) {
		return "", fmt.Errorf("zerobusEndpoint must have one host and at most one port")
	}
	port := u.Port()
	if port == "" {
		port = "443"
	} else if !proxy.ValidPort(port) {
		return "", fmt.Errorf("zerobusEndpoint port must be between 1 and 65535")
	}
	// url.Parse decodes an IPv6 zone ("%25eth0" to "%eth0"). grpc.NewClient
	// parses the target as a URL again, so keep the zone escaped.
	host = strings.Replace(host, "%", "%25", 1)
	return prefix + net.JoinHostPort(host, port), nil
}
