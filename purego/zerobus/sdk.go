// Package zerobus is a pure-Go client for Zerobus ingestion. Create an SDK with
// New, then a stream with CreateStream or a unary client with NewUnaryClient.
package zerobus

import (
	"context"
	"errors"
	"fmt"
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
// Invalid base64 fails without retry. Other values must be printable ASCII.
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
// NewUnaryClientWithProvider. A key ending in -bin must have a standard base64
// value, padded or not, without surrounding whitespace. The SDK decodes it before
// sending.
func NewStaticHeadersProvider(headers map[string]string) HeadersProvider {
	return auth.NewStaticHeadersProvider(headers)
}

// SDK creates streams and unary clients and owns their connection state.
type SDK struct {
	zerobusEndpoint string
	ucEndpoint      string
	// streamConns is the connection shared by streams when
	// WithConnectionPerStream(false) is set; nil otherwise.
	streamConns         *transport.Shared
	connectionPerStream bool
	// dialConn dials a stream connection. With TLS files, its TLS settings
	// use the file bytes it gets; nil means each handshake reads the files.
	dialConn func(*tlsFileState) (*transport.Conn, error)
	// dialUnaryConn dials the connection shared by unary clients. It differs from
	// dialConn only in keepalive settings.
	dialUnaryConn func(*tlsFileState) (*transport.Conn, error)
	// unaryConns is shared by every unary client, dialed on first use and never
	// used by streams. Guarded by mu.
	unaryConns *transport.Shared
	// tlsFiles is set when a TLS helper reads a file. Then each stream open,
	// recovery and unary attempt checks the files, and gets a new connection
	// if they changed.
	tlsFiles *managedTLS
	// Shared OAuth token cache across streams and unary clients.
	tokenCache *auth.SharedTokenCache
	httpClient *http.Client
	// ownsHTTPClient is true when the SDK built httpClient, so Close may release
	// its idle connections. A client from WithHTTPClient is never touched.
	ownsHTTPClient            bool
	dynamicSchemaFetchTimeout time.Duration

	// mu guards the open-stream set, unaryConns and the closed flag.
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

// newSDK builds an SDK around an existing connection, which streams share if it
// is not nil.
func newSDK(conn *transport.Conn, zerobusEndpoint, ucEndpoint string, cfg sdkConfig) *SDK {
	fetchTimeout := cfg.dynamicSchemaFetchTimeout
	if fetchTimeout <= 0 {
		fetchTimeout = defaultDynamicSchemaFetchTimeout
	}
	closeCtx, signalClose := context.WithCancel(context.Background())
	var streamConns *transport.Shared
	if conn != nil {
		streamConns = transport.NewShared(conn, nil, nil)
	}
	return &SDK{
		zerobusEndpoint:           strings.TrimSpace(zerobusEndpoint),
		ucEndpoint:                strings.TrimSpace(ucEndpoint),
		streamConns:               streamConns,
		connectionPerStream:       cfg.connectionPerStream,
		tokenCache:                auth.NewSharedTokenCache(),
		httpClient:                cfg.httpClient,
		ownsHTTPClient:            cfg.ownsHTTPClient,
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
// Streams created with CreateStreamWithPersonalAccessToken (zerobus_pat build
// tag) do not use it, so it may be empty when only PAT streams are created;
// CreateStream and FetchProtoDescriptorFromUC still need it. See the
// [connection URL table] for cloud-specific formats.
//
// TLS uses the host's root CAs unless WithTLSConfig or a CA or client identity
// helper changes them. The helpers also configure SDK-managed HTTP requests.
// Network dialing is lazy and happens on the first stream open or unary call.
// By default each stream has a dedicated connection;
// WithConnectionPerStream(false) shares one.
//
// [connection URL table]: https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id
func New(zerobusEndpoint, ucEndpoint string, opts ...Option) (*SDK, error) {
	cfg := defaultSDKConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var managed *managedTLS
	if cfg.tlsConfig == nil && (len(cfg.tlsSources.ca) != 0 || cfg.tlsSources.identity != nil) {
		m, err := newManagedTLS(cfg.tlsSources)
		if err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
		managed = &m
		if cfg.httpClient == nil {
			cfg.httpClient = newHTTPClient(m)
			cfg.ownsHTTPClient = true
		}
	}

	target, err := grpcTarget(zerobusEndpoint)
	if err != nil {
		return nil, &Error{Op: "New", cause: err, retryable: false}
	}

	ua, err := userAgent(cfg)
	if err != nil {
		return nil, &Error{Op: "New", cause: err, retryable: false}
	}

	dialOptions := func(files *tlsFileState, extra ...transport.DialOption) []transport.DialOption {
		dialOpts := []transport.DialOption{
			transport.WithGRPCDialOptions(grpc.WithUserAgent(ua)),
		}
		if cfg.tlsConfig != nil {
			dialOpts = append(dialOpts, transport.WithTLSConfig(cfg.tlsConfig))
		}
		if managed != nil {
			dialOpts = append(dialOpts, transport.WithTransportCredentials(newGRPCTLSCredentials(*managed, files)))
		}
		if cfg.insecureForTesting {
			// Testing only. Appended after the TLS credentials, so this option wins.
			dialOpts = append(dialOpts, transport.WithGRPCDialOptions(
				grpc.WithTransportCredentials(insecure.NewCredentials())))
		}
		return append(dialOpts, extra...)
	}

	dialConn := func(files *tlsFileState) (*transport.Conn, error) {
		return transport.Dial(target, dialOptions(files)...)
	}
	sdk := newSDK(nil, zerobusEndpoint, ucEndpoint, cfg)
	if managed != nil && managed.hasFiles() {
		sdk.tlsFiles = managed
	}
	sdk.dialConn = dialConn
	if !cfg.connectionPerStream {
		sdk.streamConns, err = sdk.dialShared(dialConn)
		if err != nil {
			return nil, &Error{Op: "New", cause: err, retryable: false}
		}
	}
	sdk.dialUnaryConn = func(files *tlsFileState) (*transport.Conn, error) {
		return transport.Dial(target, dialOptions(files, transport.WithUnaryKeepalive())...)
	}
	return sdk, nil
}

// Close terminates open streams and releases their connections, including the
// one shared by unary clients.
// It is idempotent. After Close, CreateStream, NewUnaryClient and IngestRecords
// with a non-empty batch fail, and an IngestRecords call in flight returns
// without a retry. Close does not wait for such a call, so its headers
// provider can still run briefly after Close returns. A
// FetchProtoDescriptorFromUC call in flight is canceled and returns a
// non-retryable "SDK is closed" error.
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
	streamConns := s.streamConns
	unaryConns := s.unaryConns
	s.streams = nil
	s.streamConns = nil
	s.unaryConns = nil
	s.mu.Unlock()

	errs := make([]error, len(open)+2)
	// No stream uses the unary connection, so it need not wait for teardown.
	if unaryConns != nil {
		errs[len(open)+1] = unaryConns.Close()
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
	if s.ownsHTTPClient {
		s.httpClient.CloseIdleConnections()
	}
	// Close the shared connection after stream teardown.
	if streamConns != nil {
		errs[len(open)] = streamConns.Close()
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

// CreateStreamWithProvider opens a stream with a custom HeadersProvider. See
// HeadersProvider for the required encoding of -bin metadata values.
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
	fetchCtx, cancel := context.WithCancel(ctx)
	stopOnClose := context.AfterFunc(s.closeCtx, cancel)
	defer func() {
		stopOnClose()
		cancel()
	}()
	descBytes, err := s.fetchProtoDescriptor(
		fetchCtx, tableName, clientID, clientSecret,
	)
	if err != nil {
		if s.closeCtx.Err() != nil {
			return nil, &Error{
				Op:        "FetchProtoDescriptorFromUC",
				cause:     fmt.Errorf("SDK is closed (last attempt: %w)", err),
				retryable: false,
			}
		}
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
	conns, dedicated, err := s.connectionForStream()
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	core, coreConn, err := stream.NewProtoJSONStream(
		openingCtx, conns, dedicated, params, sc.cfg, sc.callback,
	)
	if err != nil {
		if dedicated {
			_ = conns.Close()
		}
		return nil, wrapErr(op, err)
	}
	st := &Stream{
		core:                    core,
		sdk:                     s,
		recordType:              sc.recordType,
		maxBatchRecords:         positiveOrDefault(sc.cfg.MaxBatchRecords, stream.DefaultMaxBatchRecords),
		maxBufferedPayloadBytes: positiveOrDefault64(sc.cfg.MaxBufferedPayloadBytes, stream.DefaultMaxBufferedPayloadBytes),
		streamConn:              coreConn,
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

// connectionForStream gives a stream its own connection or the SDK's shared
// one. The bool is true for a connection of its own.
func (s *SDK) connectionForStream() (*transport.Shared, bool, error) {
	s.mu.Lock()
	closed, perStream, shared, dial := s.closed, s.connectionPerStream, s.streamConns, s.dialConn
	s.mu.Unlock()
	switch {
	case closed:
		return nil, false, fmt.Errorf("SDK is closed")
	case !perStream && shared == nil:
		return nil, false, fmt.Errorf("connection is unavailable")
	case !perStream:
		return shared, false, nil
	case dial == nil:
		return nil, false, fmt.Errorf("connection dialer is unavailable")
	}
	// The dial can read TLS files, so it runs without s.mu. CreateStream checks
	// the closed flag again before it keeps the stream.
	conns, err := s.dialShared(dial)
	return conns, true, err
}

// dialShared returns a connection source over dial with its first connection
// dialed. With TLS files, the source replaces the connection when the files
// changed since its dial.
func (s *SDK) dialShared(dial func(*tlsFileState) (*transport.Conn, error)) (*transport.Shared, error) {
	var conns *transport.Shared
	if s.tlsFiles == nil {
		conns = transport.NewShared(nil, func() (*transport.Conn, error) { return dial(nil) }, nil)
	} else {
		watch := &tlsWatch{tls: *s.tlsFiles}
		conns = transport.NewShared(nil, watch.dialer(dial), watch.changed)
	}
	lease, err := conns.Acquire()
	if err != nil {
		return nil, err
	}
	lease.Release()
	return conns, nil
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

// grpcTarget converts endpoint input to a grpc.NewClient target.
func grpcTarget(endpoint string) (string, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return "", fmt.Errorf("zerobusEndpoint is required")
	}
	lower := strings.ToLower(endpoint)
	if strings.HasPrefix(lower, "http://") {
		return "", fmt.Errorf("zerobusEndpoint must use HTTPS")
	}
	if !strings.HasPrefix(lower, "https://") {
		// A gRPC resolver target (scheme://... other than HTTPS) is passed
		// through; a bare host gets the default TLS port.
		if strings.Contains(endpoint, "://") {
			return endpoint, nil
		}
		if ip := net.ParseIP(strings.Trim(endpoint, "[]")); ip != nil {
			return net.JoinHostPort(ip.String(), "443"), nil
		}
		if host, port, err := net.SplitHostPort(endpoint); err == nil {
			return net.JoinHostPort(host, port), nil
		}
		return net.JoinHostPort(endpoint, "443"), nil
	}
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("zerobusEndpoint is not a valid URL: %w", err)
	}
	host := u.Hostname()
	if host == "" {
		return "", fmt.Errorf("zerobusEndpoint has no host: %q", endpoint)
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	return net.JoinHostPort(host, port), nil
}
