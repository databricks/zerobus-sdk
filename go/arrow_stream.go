package zerobus

// Arrow Flight support lets you ingest Apache Arrow RecordBatches directly into
// Databricks Delta tables using the high-performance Arrow Flight protocol.
//
// See examples/arrow/ for a complete working example.

import (
	"runtime"
	"unsafe"
)

// RecoverySetting controls automatic stream recovery.
// The zero value is RecoveryEnabled (default).
type RecoverySetting int8

const (
	// RecoveryEnabled enables automatic stream recovery (default).
	RecoveryEnabled RecoverySetting = 0
	// RecoveryDisabled disables automatic stream recovery.
	RecoveryDisabled RecoverySetting = 1
)

// IPCCompressionType controls Arrow IPC compression. The zero value (IPCCompressionDefault)
// is Zstandard compression.
type IPCCompressionType int8

const (
	// IPCCompressionDefault is Zstandard compression.
	IPCCompressionDefault IPCCompressionType = 0
	// IPCCompressionNone explicitly disables Arrow IPC compression.
	IPCCompressionNone IPCCompressionType = 1
	// IPCCompressionLZ4Frame enables LZ4 frame compression.
	IPCCompressionLZ4Frame IPCCompressionType = 2
	// IPCCompressionZstd enables Zstandard compression.
	IPCCompressionZstd IPCCompressionType = 3
)

// ArrowStreamConfigurationOptions contains configuration options for creating an Arrow Flight stream.
type ArrowStreamConfigurationOptions struct {
	// Maximum number of batches in-flight (pending acknowledgment) at once.
	// Default: 1,000. Maximum 2,305,843,009,213,693,951 on 64-bit targets and lower on
	// 32-bit targets (a larger value fails stream creation with a non-retryable error).
	MaxInflightBatches uint64

	// Enable automatic reconnects on retryable failures. When CreateRetries is nil,
	// disabling recovery also disables retries on the first open. An explicit
	// CreateRetries still applies to the first open when recovery is disabled.
	// Default: RecoveryEnabled
	Recovery RecoverySetting

	// Timeout for each recovery attempt in milliseconds. It also bounds each first-open
	// attempt, so it applies even with recovery disabled. A headers callback still
	// running at the timeout keeps running; the next attempt waits for it.
	// Default: 15,000
	RecoveryTimeoutMs uint64

	// Base delay between stream creation and recovery retries in milliseconds.
	// Each wait is this value plus random jitter of up to the same amount, so it lies
	// between this value and twice this value. A longer server RetryInfo delay, or a token
	// endpoint's Retry-After after a 408 or 429 (honored up to 60 s), takes the place of
	// this value in both, so a 60 s delay waits 60 to 120 s. A server-initiated
	// stream rotation is not a failure: its reconnect waits only a random 0 to 250 ms,
	// at most this value.
	// Default: 2,000
	RecoveryBackoffMs uint64

	// Maximum reconnect retry attempts; also used for the first open when
	// CreateRetries is nil and recovery is enabled. Default: 4.
	RecoveryRetries uint32

	// CreateRetries allows up to this many retries of the first open, independently
	// of recovery. nil (default) uses RecoveryRetries with recovery on, otherwise no
	// retries. RecoveryRetries = 0 uses the default of 4, including for the first
	// open. An explicit CreateRetries of 0 fails fast, including on auth rejection
	// without credential refresh. Reconnects still use RecoveryRetries when recovery
	// is enabled. Each first-open attempt is bounded by RecoveryTimeoutMs, also
	// while a headers callback runs: a callback still running at the timeout keeps
	// running, and the next attempt waits for it. Each retry waits as
	// RecoveryBackoffMs sets; both apply even with recovery disabled.
	CreateRetries *uint32

	// Server acknowledgment timeout in milliseconds.
	// Default: 60,000
	ServerLackOfAckTimeoutMs uint64

	// Flush operation timeout in milliseconds.
	// Default: 300,000
	FlushTimeoutMs uint64

	// Connection establishment timeout in milliseconds.
	// Default: 30,000
	ConnectionTimeoutMs uint64

	// Arrow IPC compression codec. Set IPCCompressionNone to send uncompressed payloads.
	// Default: IPCCompressionZstd
	IPCCompression IPCCompressionType

	// Maximum time in milliseconds to wait during graceful stream close.
	// nil = wait full server duration, 0 = immediate recovery, >0 = wait up to min(this, server_duration).
	// Default: nil (wait full server duration)
	StreamPausedMaxWaitTimeMs *uint64
}

// DefaultArrowStreamConfigurationOptions returns default configuration for Arrow streams
// with all fields set to their explicit default values.
func DefaultArrowStreamConfigurationOptions() *ArrowStreamConfigurationOptions {
	return &ArrowStreamConfigurationOptions{
		MaxInflightBatches:       1_000,
		Recovery:                 RecoveryEnabled,
		RecoveryTimeoutMs:        15_000,
		RecoveryBackoffMs:        2_000,
		RecoveryRetries:          4,
		ServerLackOfAckTimeoutMs: 60_000,
		FlushTimeoutMs:           300_000,
		ConnectionTimeoutMs:      30_000,
		IPCCompression:           IPCCompressionZstd,
	}
}

// ZerobusArrowStream is an active Arrow Flight stream for ingesting Arrow RecordBatches.
// Batches are supplied as Arrow IPC stream bytes produced by the Apache Arrow Go library's ipc.Writer.
type ZerobusArrowStream struct {
	ptr unsafe.Pointer
}

// CreateArrowStream creates an Arrow Flight stream authenticated with OAuth client credentials.
//
// schemaIpcBytes must be Arrow IPC stream bytes containing only the schema (no data batches).
// Produce these with ipc.NewWriter followed by Close without writing any batches.
func (s *ZerobusSdk) CreateArrowStream(
	tableName string,
	schemaIpcBytes []byte,
	clientID string,
	clientSecret string,
	options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}
	if len(schemaIpcBytes) == 0 {
		return nil, &ZerobusError{Message: "schemaIpcBytes must not be empty", IsRetryable: false}
	}

	ptr, err := sdkCreateArrowStream(s.ptr, tableName, schemaIpcBytes, clientID, clientSecret, options)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		return nil, err
	}

	stream := &ZerobusArrowStream{ptr: ptr}
	runtime.SetFinalizer(stream, func(st *ZerobusArrowStream) {
		st.Close() //nolint:errcheck
	})
	return stream, nil
}

// CreateArrowStreamWithHeadersProvider creates an Arrow Flight stream with a custom
// headers provider for authentication.
func (s *ZerobusSdk) CreateArrowStreamWithHeadersProvider(
	tableName string,
	schemaIpcBytes []byte,
	headersProvider HeadersProvider,
	options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}
	if len(schemaIpcBytes) == 0 {
		return nil, &ZerobusError{Message: "schemaIpcBytes must not be empty", IsRetryable: false}
	}

	ptr, err := sdkCreateArrowStreamWithHeadersProvider(s.ptr, tableName, schemaIpcBytes, headersProvider, options)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		return nil, err
	}

	stream := &ZerobusArrowStream{ptr: ptr}
	runtime.SetFinalizer(stream, func(st *ZerobusArrowStream) {
		st.Close() //nolint:errcheck
	})
	return stream, nil
}

// CreateArrowStreamWithFederatedToken creates an Arrow Flight stream authenticated
// by external-IdP token federation (for example Microsoft Entra ID). See
// FederatedToken and CreateStreamWithFederatedToken.
//
// schemaIpcBytes must be Arrow IPC stream bytes containing only the schema (no data batches).
func (s *ZerobusSdk) CreateArrowStreamWithFederatedToken(
	tableName string,
	schemaIpcBytes []byte,
	token *FederatedToken,
	options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}
	if !token.usable() {
		return nil, errUnbuiltFederatedToken()
	}
	if len(schemaIpcBytes) == 0 {
		return nil, &ZerobusError{Message: "schemaIpcBytes must not be empty", IsRetryable: false}
	}

	ptr, err := sdkCreateArrowStreamWithFederatedToken(s.ptr, tableName, schemaIpcBytes, token, options)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		return nil, err
	}

	stream := &ZerobusArrowStream{ptr: ptr}
	runtime.SetFinalizer(stream, func(st *ZerobusArrowStream) {
		st.Close() //nolint:errcheck
	})
	return stream, nil
}

// IngestBatch queues one Arrow RecordBatch for ingestion and returns its logical offset.
// ipcBytes must be Arrow IPC stream bytes containing exactly one RecordBatch.
// Use WaitForOffset or Flush to wait for server acknowledgment.
func (st *ZerobusArrowStream) IngestBatch(ipcBytes []byte) (int64, error) {
	if st.ptr == nil {
		return -1, &ZerobusError{Message: "Arrow stream has been closed", IsRetryable: false}
	}
	offset, err := arrowStreamIngestBatch(st.ptr, ipcBytes)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return offset, err
}

// WaitForOffset blocks until the server acknowledges the batch at the given offset.
//
// A negative offset returns a non-retryable *ZerobusError. IngestBatch rejects an
// empty batch, so no batch has a negative offset; its failure paths return -1.
func (st *ZerobusArrowStream) WaitForOffset(offset int64) error {
	if st.ptr == nil {
		return &ZerobusError{Message: "Arrow stream has been closed", IsRetryable: false}
	}
	if offset < 0 {
		return negativeOffsetError()
	}
	err := arrowStreamWaitForOffset(st.ptr, offset)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// Flush waits until all pending batches have been acknowledged by the server.
func (st *ZerobusArrowStream) Flush() error {
	if st.ptr == nil {
		return &ZerobusError{Message: "Arrow stream has been closed", IsRetryable: false}
	}
	err := arrowStreamFlush(st.ptr)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// Close gracefully shuts down the stream after flushing all pending batches.
// The stream must not be used after Close returns. Close is idempotent.
func (st *ZerobusArrowStream) Close() error {
	if st.ptr == nil {
		return nil
	}
	ptr := st.ptr
	st.ptr = nil

	err := arrowStreamClose(ptr)
	arrowStreamFree(ptr)
	return err
}

// GetUnackedBatches returns all unacknowledged batches as Arrow IPC bytes.
// Each []byte is a self-contained IPC stream (schema + one RecordBatch) that can
// be re-ingested into a new stream.
//
// IMPORTANT: Call this on a failed stream before Close(). Close() nils the
// handle and frees native resources, so a later GetUnackedBatches() call fails.
func (st *ZerobusArrowStream) GetUnackedBatches() ([][]byte, error) {
	if st.ptr == nil {
		return nil, &ZerobusError{Message: "Arrow stream has been closed", IsRetryable: false}
	}
	batches, err := arrowStreamGetUnackedBatches(st.ptr)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return batches, err
}

// IsClosed reports whether the stream has been closed or failed.
func (st *ZerobusArrowStream) IsClosed() bool {
	if st.ptr == nil {
		return true
	}
	closed := arrowStreamIsClosed(st.ptr)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return closed
}
