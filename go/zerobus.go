// Package zerobus provides a high-performance Go client for streaming data ingestion
// into Databricks Delta tables using the Zerobus service.
//
// Zerobus is a high-throughput streaming service for direct data ingestion into
// Databricks Delta tables, optimized for real-time data pipelines and high-volume workloads.
//
// # Installation
//
// This package is a CGO wrapper around a Rust core. Tagged releases and
// checkouts that include lib/ archives do not need Rust. Consumers can install
// with:
//
//	go get github.com/databricks/zerobus-sdk/go@v1.4.0
//
// Prerequisites for consumers: Go 1.21+, CGO enabled, a C compiler.
// Rust and `go generate` are required only when rebuilding the FFI.
//
// # Quick Start
//
// Create an SDK instance and stream:
//
//	sdk, err := zerobus.NewZerobusSdkWithOptions(
//	    serverEndpoint,
//	    workspaceURL,
//	    zerobus.WithApplicationName("my-app/1.0"),
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer sdk.Free()
//
//	options := zerobus.DefaultStreamConfigurationOptions()
//	options.RecordType = zerobus.RecordTypeJson
//
//	stream, err := sdk.CreateStream(
//	    zerobus.TableProperties{TableName: "catalog.schema.table"},
//	    clientID,
//	    clientSecret,
//	    options,
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	defer stream.Close()
//
// # Ingesting Data
//
// Queue records in a loop, then wait once for all acknowledgments:
//
//	for _, record := range records {
//	    if _, err := stream.IngestRecordOffset(record); err != nil {
//	        log.Fatal(err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
//
// The legacy API is still supported but deprecated. Awaiting each record is
// appropriate only for low-volume cases that require confirmation before
// continuing:
//
//	ack, err := stream.IngestRecord(`{"id": 1, "message": "Hello"}`)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	offset, err := ack.Await()
//
// Protocol Buffer records:
//
//	protoBytes, _ := proto.Marshal(myMessage)
//	offset, err := stream.IngestRecordOffset(protoBytes)
//
// # Authentication
//
// The SDK supports OAuth 2.0 authentication with Unity Catalog:
//
//	stream, err := sdk.CreateStream(
//	    tableProps,
//	    os.Getenv("DATABRICKS_CLIENT_ID"),
//	    os.Getenv("DATABRICKS_CLIENT_SECRET"),
//	    options,
//	)
//
// To authenticate with a Databricks personal access token instead (Private
// Preview; requires server-side enablement and a PAT with the `zerobus` API
// scope; not available for Arrow Flight streams), build with
// `-tags zerobus_pat`. CreateStreamWithPersonalAccessToken exists only in
// builds with that tag:
//
//	stream, err := sdk.CreateStreamWithPersonalAccessToken(
//	    tableProps,
//	    os.Getenv("DATABRICKS_TOKEN"),
//	    options,
//	)
//
// For custom authentication, implement the HeadersProvider interface:
//
//	type CustomAuth struct{}
//
//	func (a *CustomAuth) GetHeaders() (map[string]string, error) {
//	    return map[string]string{
//	        "authorization": "Bearer " + getToken(),
//	        "x-databricks-zerobus-table-name": "catalog.schema.table",
//	    }, nil
//	}
//
//	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &CustomAuth{}, options)
//
// # Error Handling
//
// Errors are categorized as retryable or non-retryable:
//
//	_, err := stream.IngestRecordOffset(data)
//	if err != nil {
//	    if zbErr, ok := err.(*zerobus.ZerobusError); ok {
//	        if zbErr.Retryable() {
//	            // Transient. The SDK recovers while Recovery is enabled and has
//	            // retries left; once it stops, every ingest returns the stored
//	            // cause, so read GetUnackedRecords(), Close(), and retry on a new stream.
//	        } else {
//	            // Fatal error, manual intervention needed
//	        }
//	    }
//	}
//
// # Performance
//
// Ingestion is asynchronous and pipelined. Queue records without waiting in
// the loop, then call Flush once. Prefer IngestRecordsOffset for hot paths to
// amortize cgo overhead:
//
//	for _, data := range records {
//	    if _, err := stream.IngestRecordOffset(data); err != nil {
//	        log.Fatal(err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
//
// # Static Linking
//
// This SDK uses static linking of the Rust FFI layer, resulting in self-contained
// Go binaries with no runtime dependencies or library path configuration needed.
//
// For more information, visit: https://github.com/databricks/zerobus-sdk/go
package zerobus

import (
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"unicode/utf8"
	"unsafe"
)

// ZerobusSdk is the main entry point for interacting with the Zerobus ingestion service.
// It manages the connection to the Zerobus endpoint and Unity Catalog.
type ZerobusSdk struct {
	ptr unsafe.Pointer
}

// ZerobusStream represents an active JSON or Protocol Buffer stream for ingesting records.
// Records can be ingested concurrently and will be acknowledged asynchronously.
type ZerobusStream struct {
	ptr unsafe.Pointer
	// ackKey is the stream's ackCallbackRegistry key, or 0 without a callback.
	ackKey uint64
	// closeMu serializes the first Close with the rest of the Close calls that
	// reach it. A Close that finds closed set returns without taking it, so a
	// callback that calls Close never waits for the Close that is draining it.
	closeMu sync.Mutex
	// closed is set by Close before its FFI drain, so a call that starts
	// during the drain (for example, from an AckCallback) fails fast.
	closed atomic.Bool
	// mu guards the native pointer's lifetime. Each method holds the read side
	// across its FFI call (see enter). Close takes the write side only to clear
	// ptr, never around streamFree, which can wait for a callback.
	mu sync.RWMutex
}

// enter takes the read side of st.mu and returns the native pointer. ok is
// false once Close has started; then the caller must not use the pointer and
// must not call leave. Otherwise the caller must call leave (defer it).
func (st *ZerobusStream) enter() (ptr unsafe.Pointer, ok bool) {
	// Fail fast once Close has started: a call must not wait in RLock behind
	// Close's pending write lock. Check again under the lock.
	if st.closed.Load() {
		return nil, false
	}
	st.mu.RLock()
	// A zero-value stream has no native pointer; it reads as closed.
	if st.closed.Load() || st.ptr == nil {
		st.mu.RUnlock()
		return nil, false
	}
	return st.ptr, true
}

// leave releases the read side taken by enter.
func (st *ZerobusStream) leave() {
	st.mu.RUnlock()
}

type sdkOptions struct {
	applicationName     string
	producerID          string
	connectionPerStream *bool
}

// SdkOption configures a ZerobusSdk created with NewZerobusSdkWithOptions.
type SdkOption func(*sdkOptions)

// WithApplicationName appends a caller-supplied identifier, such as
// "my-app/1.0", to the HTTP user-agent header. Leading and trailing whitespace
// is trimmed, and empty or whitespace-only names are ignored. The SDK value in
// the header is "zerobus-sdk-go/<version>[ producer/<id>][ <name>]".
//
// An invalid UTF-8 name, a name containing a NUL byte, or a name that is not a
// valid HTTP header value causes NewZerobusSdkWithOptions to return a
// non-retryable construction error.
func WithApplicationName(name string) SdkOption {
	name = strings.TrimSpace(name)
	return func(options *sdkOptions) {
		options.applicationName = name
	}
}

// WithProducerID sets a producer id: the name of the application or component
// that writes the data. Unlike WithApplicationName, which names the client
// software and its version (for example "my-app/1.0"), the producer id is a
// stable name for the writer, with no version. The SDK sends it as a
// "producer/<id>" token in the HTTP user-agent header, right after the SDK
// prefix and before the application name:
// "zerobus-sdk-go/<version>[ producer/<id>][ <name>]". Leading
// and trailing whitespace is trimmed. An empty or whitespace-only id means no
// producer id, and the last WithProducerID wins. A user-agent returned by a
// HeadersProvider is sent before the SDK value in the same header.
//
// NewZerobusSdkWithOptions returns a non-retryable construction error if the
// trimmed id is longer than 128 bytes, holds a byte other than an ASCII letter,
// digit or one of !#$%&'*+-.^_`|~/, contains a NUL byte, or is not valid UTF-8.
// It also returns one if a producer id is set and the application name is not
// ASCII. A user-agent from a headers provider must be ASCII: the SDK does
// not check it, and the server drops a non-ASCII user-agent. If it holds a
// producer/ token, the server uses that token, not the one set with
// WithProducerID.
func WithProducerID(id string) SdkOption {
	id = strings.TrimSpace(id)
	return func(options *sdkOptions) {
		options.producerID = id
	}
}

// WithConnectionPerStream controls whether every JSON/protobuf ingestion
// stream receives a dedicated gRPC connection. It is enabled by default. Pass
// false to multiplex all streams created by the SDK over one shared HTTP/2
// connection.
func WithConnectionPerStream(enabled bool) SdkOption {
	return func(options *sdkOptions) {
		options.connectionPerStream = &enabled
	}
}

// NewZerobusSdk creates a new SDK instance.
//
// Parameters:
//   - zerobusEndpoint: The gRPC endpoint for the Zerobus service
//   - unityCatalogURL: The Databricks workspace URL for OAuth token acquisition
//
// See the [connection URL table] for cloud-specific formats.
//
// Returns an error if:
//   - Invalid endpoint URLs
//   - Unable to extract workspace ID from the Zerobus endpoint
//   - The native library ABI is incompatible (a non-retryable *ZerobusError)
//
// [connection URL table]: https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id
func NewZerobusSdk(zerobusEndpoint, unityCatalogURL string) (*ZerobusSdk, error) {
	return newZerobusSdk(zerobusEndpoint, unityCatalogURL, sdkOptions{})
}

// NewZerobusSdkWithOptions creates an SDK instance with optional settings.
// Use WithApplicationName to add an application identifier to the user-agent
// header sent on every Zerobus request. Use WithProducerID to name the writer.
// Use WithConnectionPerStream(false) to opt into sharing one connection;
// dedicated connections are the default.
//
// Application names are trimmed before use, and blank values are ignored.
// Invalid UTF-8, NUL bytes, and values that are invalid in an HTTP header cause
// this function to return a non-retryable construction error. An invalid
// producer id (see WithProducerID) also causes a non-retryable construction
// error. An incompatible native library ABI also returns a non-retryable
// *ZerobusError.
//
// Existing callers that do not need options should continue to use
// NewZerobusSdk.
//
// Example:
//
//	sdk, err := zerobus.NewZerobusSdkWithOptions(
//	    serverEndpoint,
//	    workspaceURL,
//	    zerobus.WithApplicationName("my-app/1.0"),
//	)
func NewZerobusSdkWithOptions(
	zerobusEndpoint string,
	unityCatalogURL string,
	opts ...SdkOption,
) (*ZerobusSdk, error) {
	var resolved sdkOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&resolved)
		}
	}
	return newZerobusSdk(zerobusEndpoint, unityCatalogURL, resolved)
}

func newZerobusSdk(
	zerobusEndpoint string,
	unityCatalogURL string,
	opts sdkOptions,
) (*ZerobusSdk, error) {
	if strings.IndexByte(opts.applicationName, 0) >= 0 {
		return nil, &ZerobusError{
			Message:     "application name must not contain a NUL byte",
			IsRetryable: false,
		}
	}
	if !utf8.ValidString(opts.applicationName) {
		return nil, &ZerobusError{
			Message:     "application name must be valid UTF-8",
			IsRetryable: false,
		}
	}
	if strings.IndexByte(opts.producerID, 0) >= 0 {
		return nil, &ZerobusError{
			Message:     "producer id must not contain a NUL byte",
			IsRetryable: false,
		}
	}
	if !utf8.ValidString(opts.producerID) {
		return nil, &ZerobusError{
			Message:     "producer id must be valid UTF-8",
			IsRetryable: false,
		}
	}

	ptr, err := sdkNew(zerobusEndpoint, unityCatalogURL, opts)
	if err != nil {
		return nil, err
	}

	sdk := &ZerobusSdk{ptr: ptr}

	// Set up finalizer for automatic cleanup
	runtime.SetFinalizer(sdk, func(s *ZerobusSdk) {
		s.Free()
	})

	return sdk, nil
}

// Free explicitly releases resources associated with the SDK.
// The SDK cannot be used after calling Free().
// Note: This is automatically called by the garbage collector, but can be called explicitly for deterministic cleanup.
// Free must not run concurrently with other ZerobusSdk methods.
func (s *ZerobusSdk) Free() {
	if s.ptr != nil {
		sdkFree(s.ptr)
		s.ptr = nil
	}
}

// CreateStream creates a new JSON or Protocol Buffer stream for ingesting records into a Databricks table.
// This method uses OAuth 2.0 client credentials flow for authentication.
//
// Parameters:
//   - tableProps: Table properties including name and optional protobuf descriptor
//   - clientID: OAuth 2.0 client ID
//   - clientSecret: OAuth 2.0 client secret
//   - options: Stream configuration options (nil for defaults)
//
// Returns an error if:
//   - Invalid table name format
//   - Authentication fails
//   - Insufficient permissions
//   - Network connectivity issues
//
// Example:
//
//	stream, err := sdk.CreateStream(
//	    TableProperties{
//	        TableName: "catalog.schema.table",
//	        DescriptorProto: descriptorBytes,
//	    },
//	    clientID,
//	    clientSecret,
//	    nil, // use default options
//	)
func (s *ZerobusSdk) CreateStream(
	tableProps TableProperties,
	clientID string,
	clientSecret string,
	options *StreamConfigurationOptions,
) (*ZerobusStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreateStream(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		clientID,
		clientSecret,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}

	stream := &ZerobusStream{ptr: ptr, ackKey: ackKey}

	// Set up finalizer for automatic cleanup
	runtime.SetFinalizer(stream, func(st *ZerobusStream) {
		st.Close()
	})

	return stream, nil
}

// HeadersProvider is an interface for providing custom authentication headers.
// Implement this interface to provide custom authentication logic.
// A user-agent value returned by a HeadersProvider is sent before the SDK value
// in the same header. A user-agent from a headers provider must be ASCII: the
// SDK does not check it, and the server drops a non-ASCII user-agent.
// If it holds a producer/ token, the server uses that token, not the one set
// with WithProducerID.
//
// Example:
//
//	type CustomHeadersProvider struct{}
//
//	func (c *CustomHeadersProvider) GetHeaders() (map[string]string, error) {
//	    return map[string]string{
//	        "authorization": "Bearer custom-token",
//	        "x-databricks-zerobus-table-name": "catalog.schema.table",
//	    }, nil
//	}
//
// The SDK owns the provider for the stream's lifetime and releases it only
// after any in-flight GetHeaders call (including one during connection
// recovery) has returned — so a slow GetHeaders racing stream teardown is
// never invoked on a released provider. GetHeaders may be called from an
// internal SDK worker thread, so implementations must be safe to use from a
// goroutine other than the one that created the stream.
//
// One call runs at a time per stream; the SDK cannot interrupt it, so put a
// timeout inside it. A GetHeaders call can still be running after a failed
// create returns; state it uses must stay valid until it returns. A call from
// a failed create can still be running when a later create calls the same
// provider, so calls can overlap, and a provider shared by several streams
// can get concurrent calls. Make the provider safe for concurrent calls.
//
// A header name or value containing a NUL byte, an error, or a panic in
// GetHeaders fails the request; the SDK sends no headers for it.
type HeadersProvider interface {
	// GetHeaders returns the headers to be used for authentication.
	// This method will be called by the SDK when authentication is needed.
	GetHeaders() (map[string]string, error)
}

// CreateStreamWithHeadersProvider creates a new JSON or Protocol Buffer stream using a custom headers provider.
// This is useful for testing or when you need custom authentication logic.
//
// Parameters:
//   - tableProps: Table properties including name and optional protobuf descriptor
//   - headersProvider: Custom implementation of HeadersProvider interface
//   - options: Stream configuration options (nil for defaults)
//
// Returns an error if:
//   - Invalid table name format
//   - Headers provider returns an error
//   - Network connectivity issues
//
// Example:
//
//	provider := &CustomHeadersProvider{}
//	stream, err := sdk.CreateStreamWithHeadersProvider(
//	    TableProperties{TableName: "catalog.schema.table"},
//	    provider,
//	    nil, // use default options
//	)
func (s *ZerobusSdk) CreateStreamWithHeadersProvider(
	tableProps TableProperties,
	headersProvider HeadersProvider,
	options *StreamConfigurationOptions,
) (*ZerobusStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreateStreamWithHeadersProvider(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		headersProvider,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}

	stream := &ZerobusStream{ptr: ptr, ackKey: ackKey}

	// Set up finalizer for automatic cleanup
	runtime.SetFinalizer(stream, func(st *ZerobusStream) {
		st.Close()
	})

	return stream, nil
}

// CreateStreamWithFederatedToken creates a new JSON or Protocol Buffer stream
// authenticated by external-IdP token federation (for example Microsoft Entra ID)
// instead of a Databricks OAuth client secret.
//
// The SDK calls the token's IdpTokenSupplier for the current IdP token, exchanges
// it for a Zerobus-scoped Databricks token, caches the exchanged token, and
// refreshes it before it expires. See FederatedToken.
//
// Parameters:
//   - tableProps: Table properties including name and optional protobuf descriptor
//   - token: The federated identity, from NewFederatedToken
//   - options: Stream configuration options (nil for defaults)
//
// Example:
//
//	token, err := zerobus.NewFederatedToken(fetchEntraIDToken)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	stream, err := sdk.CreateStreamWithFederatedToken(
//	    zerobus.TableProperties{TableName: "catalog.schema.table"},
//	    token,
//	    options,
//	)
func (s *ZerobusSdk) CreateStreamWithFederatedToken(
	tableProps TableProperties,
	token *FederatedToken,
	options *StreamConfigurationOptions,
) (*ZerobusStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}
	if !token.usable() {
		return nil, errUnbuiltFederatedToken()
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreateStreamWithFederatedToken(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		token,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}

	stream := &ZerobusStream{ptr: ptr, ackKey: ackKey}

	// Set up finalizer for automatic cleanup
	runtime.SetFinalizer(stream, func(st *ZerobusStream) {
		st.Close()
	})

	return stream, nil
}

// IngestRecord ingests a record into the stream and returns an acknowledgment.
// This method blocks until the record is queued and the offset is available.
//
// Deprecated: This API is maintained for backwards compatibility.
// Use IngestRecordOffset() for a simpler API that returns the offset directly.
//
// The payload parameter accepts either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// Returns:
//   - *RecordAck: An acknowledgment containing the offset (available immediately)
//   - error: Any error that occurred during ingestion
//
// The record type is automatically detected based on the payload type.
//
// Examples:
//
//	// Old API (still works but deprecated)
//	ack, err := stream.IngestRecord(`{"field": "value1"}`)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	offset, err := ack.Await()
//
//	// Preferred: Use IngestRecordOffset instead
//	offset, err := stream.IngestRecordOffset(`{"field": "value1"}`)
func (st *ZerobusStream) IngestRecord(payload interface{}) (*RecordAck, error) {
	ptr, ok := st.enter()
	if !ok {
		return nil, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	var offset int64
	var err error

	switch v := payload.(type) {
	case []byte:
		offset, err = streamIngestProtoRecord(ptr, v)
	case string:
		offset, err = streamIngestJSONRecord(ptr, v)
	default:
		return nil, &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)

	if err != nil {
		return nil, err
	}

	return &RecordAck{
		stream: st,
		offset: offset,
	}, nil
}

// IngestRecordOffset ingests a record into the stream and returns the offset directly.
// This is the preferred API for ingesting records.
// This method returns as soon as the record is queued; the SDK sends it and
// tracks its acknowledgment in the background.
//
// The idiomatic flow is to ingest in a loop and call Flush() to confirm
// durability. Use WaitForOffset() with the returned offset when you need to
// confirm a specific record before continuing (acks are ordered, so the last
// offset confirms the whole group); prefer Flush() for bulk durability. Avoid
// calling WaitForOffset() after every record in a tight loop, since that limits
// throughput to one record per round-trip.
//
// The payload parameter accepts either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// Returns:
//   - int64: The offset of the ingested record
//   - error: Any error that occurred during ingestion
//
// The record type is automatically detected based on the payload type.
//
// Examples:
//
//	// High throughput: ingest in a loop without waiting, then flush once.
//	for _, r := range records {
//	    if _, err := stream.IngestRecordOffset(r); err != nil {
//	        log.Fatal(err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
func (st *ZerobusStream) IngestRecordOffset(payload interface{}) (int64, error) {
	ptr, ok := st.enter()
	if !ok {
		return -1, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	var offset int64
	var err error

	switch v := payload.(type) {
	case []byte:
		offset, err = streamIngestProtoRecord(ptr, v)
	case string:
		offset, err = streamIngestJSONRecord(ptr, v)
	default:
		return -1, &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)

	if err != nil {
		return -1, err
	}

	return offset, nil
}

// IngestRecordNowait ingests a record into the stream without waiting for it to be queued (fire-and-forget).
// The function returns immediately after spawning a background task to queue the record.
// Ingestion errors from the background task are silently ignored.
//
// The payload parameter accepts either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// Returns an error only for argument validation failures (e.g. nil stream, invalid payload type).
//
// Note: The stream must remain open until all background tasks have completed.
//
// Example:
//
//	err := stream.IngestRecordNowait(`{"field": "value"}`)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
func (st *ZerobusStream) IngestRecordNowait(payload interface{}) error {
	ptr, ok := st.enter()
	if !ok {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	var err error
	switch v := payload.(type) {
	case []byte:
		err = streamIngestProtoRecordNowait(ptr, v)
	case string:
		err = streamIngestJSONRecordNowait(ptr, v)
	default:
		return &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// IngestRecordsNowait ingests a batch of records without waiting for them to be queued (fire-and-forget).
// Returns immediately after the records are handed off; ingestion errors from the background task are silently ignored.
//
// The records parameter accepts a slice where each element is either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// All records in the batch must be of the same type.
// Returns an error only for argument validation failures (nil stream, mixed types, invalid payload type).
//
// Note: The stream must remain open until all background tasks have completed.
//
// Example:
//
//	err := stream.IngestRecordsNowait([]interface{}{
//	    `{"field": "value1"}`,
//	    `{"field": "value2"}`,
//	})
//	if err != nil {
//	    log.Fatal(err)
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
func (st *ZerobusStream) IngestRecordsNowait(records []interface{}) error {
	ptr, ok := st.enter()
	if !ok {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()
	if len(records) == 0 {
		return nil
	}

	switch records[0].(type) {
	case []byte:
		byteRecords := make([][]byte, len(records))
		for i, r := range records {
			b, ok := r.([]byte)
			if !ok {
				return &ZerobusError{Message: "All records in batch must be of the same type ([]byte)", IsRetryable: false}
			}
			byteRecords[i] = b
		}
		err := streamIngestProtoRecordsNowait(ptr, byteRecords)
		// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
		runtime.KeepAlive(st)
		return err
	case string:
		stringRecords := make([]string, len(records))
		for i, r := range records {
			s, ok := r.(string)
			if !ok {
				return &ZerobusError{Message: "All records in batch must be of the same type (string)", IsRetryable: false}
			}
			stringRecords[i] = s
		}
		err := streamIngestJSONRecordsNowait(ptr, stringRecords)
		// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
		runtime.KeepAlive(st)
		return err
	default:
		return &ZerobusError{Message: "Invalid payload type: must be []byte or string", IsRetryable: false}
	}
}

// IngestRecordsOffset ingests a batch of records into the stream and returns one offset for the entire batch.
// This is an optimized API for ingesting multiple records at once.
// This method returns as soon as the batch is queued; the server round-trip
// happens in the background.
//
// Prefer this batch API over single-record calls in hot paths. The idiomatic
// flow is to ingest your batches in a loop and call Flush() to confirm
// durability. Use WaitForOffset() with a returned offset when you need to
// confirm a specific batch before continuing (acks are ordered, so the last
// offset confirms the whole group); prefer Flush() for bulk durability. Avoid
// calling WaitForOffset() after every batch in a tight loop, since that limits
// throughput to one batch per round-trip.
//
// The records parameter accepts a slice where each element is either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// All records in the batch must be of the same type (all protobuf or all JSON).
//
// Returns:
//   - int64: One offset that represents the entire batch
//   - error: Any error that occurred during ingestion
//
// If the batch is empty, returns -1 with no error.
//
// Example:
//
//	// Ingest a batch of JSON records
//	records := []interface{}{
//	    `{"field": "value1"}`,
//	    `{"field": "value2"}`,
//	    `{"field": "value3"}`,
//	}
//	batchOffset, err := stream.IngestRecordsOffset(records)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
//	log.Printf("Batch ingested with offset: %d", batchOffset)
func (st *ZerobusStream) IngestRecordsOffset(records []interface{}) (int64, error) {
	ptr, ok := st.enter()
	if !ok {
		return -1, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	if len(records) == 0 {
		return -1, nil
	}

	// Determine the type from the first record
	switch records[0].(type) {
	case []byte:
		// Convert to [][]byte
		byteRecords := make([][]byte, len(records))
		for i, r := range records {
			b, ok := r.([]byte)
			if !ok {
				return -1, &ZerobusError{
					Message:     "All records in batch must be of the same type ([]byte)",
					IsRetryable: false,
				}
			}
			byteRecords[i] = b
		}
		offset, err := streamIngestProtoRecords(ptr, byteRecords)
		// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
		runtime.KeepAlive(st)
		return offset, err

	case string:
		// Convert to []string
		stringRecords := make([]string, len(records))
		for i, r := range records {
			s, ok := r.(string)
			if !ok {
				return -1, &ZerobusError{
					Message:     "All records in batch must be of the same type (string)",
					IsRetryable: false,
				}
			}
			stringRecords[i] = s
		}
		offset, err := streamIngestJSONRecords(ptr, stringRecords)
		// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
		runtime.KeepAlive(st)
		return offset, err

	default:
		return -1, &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
}

// WaitForOffset blocks until the server acknowledges the record at the specified offset.
// This allows explicit control over when to wait for acknowledgments.
//
// Use this with offsets returned from IngestRecordOffset() to confirm a specific
// record before continuing, without waiting for all pending records (unlike Flush).
// Acks are ordered, so waiting on the last offset of a group confirms all prior
// offsets too.
//
// Use this when you need to confirm a specific record; prefer Flush() for bulk
// durability (ingest in a loop, then Flush() once). Avoid calling WaitForOffset()
// after every record in a tight loop, since that limits throughput to one record
// per round-trip.
//
// Example:
//
//	// Confirm a group of records with a single wait on the last offset.
//	var last int64
//	for _, r := range records {
//	    last, _ = stream.IngestRecordOffset(r)
//	}
//	if err := stream.WaitForOffset(last); err != nil { // confirms all prior offsets too
//	    log.Printf("Record at offset %d failed: %v", last, err)
//	}
func (st *ZerobusStream) WaitForOffset(offset int64) error {
	ptr, ok := st.enter()
	if !ok {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	err := streamWaitForOffset(ptr, offset)
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// GetUnackedRecords retrieves all records that have not yet been acknowledged by the server.
//
// IMPORTANT: Call this on a failed stream before Close(). Close() nils the
// handle and frees native resources, so a later GetUnackedRecords() call fails.
//
// Use this method to:
//   - Retrieve unacknowledged records after stream failure for retry logic
//   - Inspect payloads that were queued but not acked, before Close()
//   - Implement custom retry strategies after stream errors
//
// Returns a slice where each element is either:
//   - []byte for Protocol Buffer encoded records
//   - string for JSON encoded records
//
// Returns an empty slice if there are no unacknowledged records.
//
// Example:
//
//	if err := stream.Flush(); err != nil {
//	    unacked, err := stream.GetUnackedRecords()
//	    if err != nil {
//	        log.Printf("could not inspect unacked records: %v", err)
//	    } else {
//	        log.Printf("Failed to acknowledge %d records", len(unacked))
//	    }
//	}
//	_ = stream.Close()
func (st *ZerobusStream) GetUnackedRecords() ([]interface{}, error) {
	ptr, ok := st.enter()
	if !ok {
		return nil, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	records, err := streamGetUnackedRecords(ptr)
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return records, err
}

// Flush blocks until all pending records have been acknowledged by the server.
// This ensures durability guarantees before proceeding.
//
// This is the idiomatic way to confirm durability for high-throughput ingestion:
// ingest many records via IngestRecordOffset()/IngestRecordsOffset() in a loop,
// then call Flush() once. Use WaitForOffset() instead when you only need to
// confirm a specific record rather than everything queued so far.
//
// Returns an error if:
//   - Flush timeout is exceeded
//   - Any record fails with a non-retryable error
//
// Example:
//
//	for _, r := range records {
//	    if _, err := stream.IngestRecordOffset(r); err != nil {
//	        log.Printf("Ingest failed: %v", err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Printf("Flush failed: %v", err)
//	}
func (st *ZerobusStream) Flush() error {
	ptr, ok := st.enter()
	if !ok {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}
	defer st.leave()

	err := streamFlush(ptr)
	// The FFI borrows ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// Close gracefully closes the stream after flushing all pending records.
// This method ensures all records are durably stored before closing the connection.
//
// The stream cannot be used after calling Close().
// Note: This is automatically called by the garbage collector, but should be called explicitly
// when done with the stream to ensure timely resource cleanup and proper error handling.
//
// With an AckCallback, Close waits for running callbacks for up to
// CallbackMaxWaitTimeMs (CallbackWaitForever: no limit). If a callback still
// runs then, Close returns, and the SDK frees the native stream in the
// background once that callback returns. If the callback never returns, the
// native stream is never freed. No callback starts after Close returns.
// Call Close explicitly then: the SDK keeps the callback reachable until Close,
// so a callback that refers to its stream keeps the stream from being collected,
// and a finalizer-run Close would hold Go's finalizer goroutine during the
// wait. A second Close, including one from a callback, returns nil at once.
// Calls that start after Close, including an AckCallback's Nowait calls,
// return a non-retryable "Stream has been closed" error.
//
// Returns an error if:
//   - Flush fails
//   - A stream failure already closed the stream while records were unacknowledged
//   - Unable to close the gRPC connection
//
// A deferred Close drops its error, so call Flush and check its error to confirm that
// every record was acknowledged.
//
// Example:
//
//	defer stream.Close()
func (st *ZerobusStream) Close() error {
	// A second Close returns at once, even while the first one waits for a
	// callback that may be the caller. The check under closeMu covers a Close
	// that started before the first one set closed.
	if st.closed.Load() {
		return nil
	}
	st.closeMu.Lock()
	defer st.closeMu.Unlock()
	if st.closed.Load() {
		return nil // Already closed
	}
	if st.ptr == nil {
		return nil // Zero-value stream: nothing to close
	}

	// Mark closed before the FFI drain. Calls that start from now on fail,
	// including an AckCallback's Nowait call during the drain.
	st.closed.Store(true)
	ptr := st.ptr

	// The FFI close flushes and waits for callbacks without holding st.mu, so
	// a callback's Nowait call can take the read side and see closed.
	err := streamClose(ptr)
	// Take the write side only to clear the pointer. Calls in progress hold the
	// read side, so none is in flight once the lock is ours. The free runs
	// after the unlock: it can wait for a callback, and a callback's Nowait call
	// needs the read side.
	st.mu.Lock()
	st.ptr = nil
	st.mu.Unlock()
	// Always free, even if close fails; the FFI cleans up pending acks and
	// aborts background tasks.
	releaseNative(st.ackKey, ptr, streamFree)
	st.ackKey = 0

	return err
}
