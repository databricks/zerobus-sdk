//go:build zerobus_arrow

package zerobus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/databricks/zerobus-sdk/purego/internal/arrowproto"
	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// ArrowCompression selects the compression used for Arrow IPC buffers.
type ArrowCompression uint8

const (
	// ArrowCompressionZstd is the default.
	ArrowCompressionZstd ArrowCompression = iota
	// ArrowCompressionLZ4 uses LZ4 frame compression.
	ArrowCompressionLZ4
	// ArrowCompressionNone sends uncompressed IPC buffers.
	ArrowCompressionNone
)

// ArrowStreamOptions configures an Arrow stream. Its zero value uses the
// defaults. It applies only to Arrow streams.
//
// MaxInflightBatches defaults to 1,000. MaxBufferedPayloadBytes defaults to
// 64 MiB and also limits individual decoded IPC bodies. Either limit can apply
// backpressure first. A single estimated batch larger than the byte limit fails.
// A positive buffer limit must be at least 65,600 bytes; schema and batch data
// need additional space. MaxPayloadBytes defaults to just under 10 MiB; its
// minimum is 129 bytes.
// Non-positive numeric limits and durations use the default, except a negative
// MaxPayloadBytes is rejected. CreateRetries nil follows Recovery; a pointer to
// zero disables first-open retries. StreamPausedMaxWait nil uses the server wait;
// a pointer to zero skips the ack wait.
//
// The recovery timeout is 15 seconds, recovery backoff is 2 seconds plus up to
// 2 seconds of jitter, recovery retries are 4, the lack-of-ack timeout is 60
// seconds, and the flush timeout is 5 minutes. Recovery is enabled by default.
type ArrowStreamOptions struct {
	Compression             ArrowCompression
	MaxInflightBatches      int
	MaxBufferedPayloadBytes int64
	MaxPayloadBytes         int
	Recovery                RecoverySetting
	RecoveryRetries         int
	CreateRetries           *int
	RecoveryTimeout         time.Duration
	RecoveryBackoff         time.Duration
	LackOfAckTimeout        time.Duration
	FlushTimeout            time.Duration
	StreamPausedMaxWait     *time.Duration
	WaitForReady            bool
	AckCallback             AckCallback
}

func (o *ArrowStreamOptions) config() (stream.Config, arrowproto.Options, error) {
	cfg := stream.DefaultConfig()
	cfg.MaxInflight = 1000
	options := arrowproto.Options{Compression: arrowproto.CompressionZstd}
	if o == nil {
		return cfg, options, nil
	}
	switch o.Compression {
	case ArrowCompressionZstd:
	case ArrowCompressionLZ4:
		options.Compression = arrowproto.CompressionLZ4
	case ArrowCompressionNone:
		options.Compression = arrowproto.CompressionNone
	default:
		return cfg, options, fmt.Errorf("Compression is invalid")
	}
	if o.MaxPayloadBytes < 0 || (o.MaxPayloadBytes > 0 && o.MaxPayloadBytes < 129) {
		return cfg, options, fmt.Errorf("MaxPayloadBytes must be zero or at least 129")
	}
	if o.MaxBufferedPayloadBytes > 0 && o.MaxBufferedPayloadBytes < arrowproto.MinimumBufferedPayloadBytes {
		return cfg, options, fmt.Errorf("MaxBufferedPayloadBytes must be at least %d when set", arrowproto.MinimumBufferedPayloadBytes)
	}
	if o.Recovery != RecoveryEnabled && o.Recovery != RecoveryDisabled {
		return cfg, options, fmt.Errorf("Recovery is invalid")
	}
	if o.CreateRetries != nil && *o.CreateRetries < 0 {
		return cfg, options, fmt.Errorf("CreateRetries must be non-negative")
	}
	if o.StreamPausedMaxWait != nil && *o.StreamPausedMaxWait < 0 {
		return cfg, options, fmt.Errorf("StreamPausedMaxWait must be non-negative")
	}
	if o.MaxInflightBatches > 0 {
		cfg.MaxInflight = o.MaxInflightBatches
	}
	if o.MaxBufferedPayloadBytes > 0 {
		cfg.MaxBufferedPayloadBytes = o.MaxBufferedPayloadBytes
	}
	if o.MaxPayloadBytes > 0 {
		cfg.MaxPayloadBytes = o.MaxPayloadBytes
	}
	cfg.Recovery = o.Recovery
	if o.RecoveryRetries > 0 {
		cfg.RecoveryRetries = o.RecoveryRetries
	}
	if o.CreateRetries != nil {
		value := *o.CreateRetries
		cfg.CreateRetries = &value
	}
	if o.RecoveryTimeout > 0 {
		cfg.RecoveryTimeout = o.RecoveryTimeout
	}
	if o.RecoveryBackoff > 0 {
		cfg.RecoveryBackoff = o.RecoveryBackoff
	}
	if o.LackOfAckTimeout > 0 {
		cfg.LackOfAckTimeout = o.LackOfAckTimeout
	}
	if o.FlushTimeout > 0 {
		cfg.FlushTimeout = o.FlushTimeout
	}
	if o.StreamPausedMaxWait != nil {
		value := *o.StreamPausedMaxWait
		cfg.StreamPausedMaxWait = &value
	}
	return cfg, options, nil
}

// ArrowStream is a Beta Arrow Flight stream, available with zerobus_arrow.
// Its public API intentionally uses arrow-go's Schema and RecordBatch types.
// Queue batches in a loop, then call Flush. Close releases the stream.
type ArrowStream struct {
	core     *arrowproto.FlightCore
	sdk      *SDK
	conn     io.Closer
	connOnce sync.Once
	connErr  error
}

// CreateArrowStream opens an OAuth-authenticated Arrow stream. A nil options
// value uses the defaults. Creation runs in the background unless WaitForReady
// is set. schema must match every submitted batch.
func (s *SDK) CreateArrowStream(ctx context.Context, tableName, clientID, clientSecret string, schema *arrow.Schema, options *ArrowStreamOptions) (*ArrowStream, error) {
	const op = "CreateArrowStream"
	authOpts := []auth.OAuthOption{auth.WithSharedTokenCache(s.tokenCache)}
	if s.httpClient != nil {
		authOpts = append(authOpts, auth.WithHTTPClient(s.httpClient))
	}
	provider, err := auth.NewOAuthHeadersProvider(clientID, clientSecret, s.zerobusEndpoint, s.ucEndpoint, authOpts...)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return s.createArrowStream(ctx, op, tableName, provider, schema, options)
}

// CreateArrowStreamWithProvider opens a Beta Arrow stream with custom headers.
func (s *SDK) CreateArrowStreamWithProvider(ctx context.Context, tableName string, provider HeadersProvider, schema *arrow.Schema, options *ArrowStreamOptions) (*ArrowStream, error) {
	const op = "CreateArrowStreamWithProvider"
	if provider == nil {
		return nil, &Error{Op: op, cause: fmt.Errorf("headers provider is required"), retryable: false}
	}
	return s.createArrowStream(ctx, op, tableName, provider, schema, options)
}

func (s *SDK) createArrowStream(ctx context.Context, op, tableName string, provider HeadersProvider, schema *arrow.Schema, options *ArrowStreamOptions) (*ArrowStream, error) {
	if strings.TrimSpace(tableName) == "" {
		return nil, &Error{Op: op, cause: fmt.Errorf("table name is required"), retryable: false}
	}
	cfg, arrowOpts, err := options.config()
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	if schema == nil {
		return nil, &Error{Op: op, cause: fmt.Errorf("schema is required"), retryable: false}
	}
	var wait bool
	var callback AckCallback
	if options != nil {
		wait, callback = options.WaitForReady, options.AckCallback
	}
	openingCtx := context.WithoutCancel(ctx)
	if wait {
		openingCtx = ctx
	}
	conn, dedicated, err := s.connectionForStream()
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	params := stream.StreamParams{TableName: tableName, HeadersProvider: provider}
	var core *arrowproto.FlightCore
	var closer io.Closer
	if dedicated {
		core, closer, err = arrowproto.NewFlightCoreWithDial(openingCtx, conn, s.dialConn, params, cfg, schema, arrowOpts, callback)
	} else {
		core, err = arrowproto.NewFlightCore(openingCtx, conn, params, cfg, schema, arrowOpts, callback)
	}
	if err != nil {
		if dedicated {
			_ = conn.Close()
		}
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	st := &ArrowStream{core: core, sdk: s, conn: closer}
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		_ = st.terminate()
		return nil, &Error{Op: op, cause: fmt.Errorf("SDK is closed"), retryable: false}
	}
	s.streams[st] = struct{}{}
	s.mu.Unlock()
	if wait {
		if err := core.WaitReady(ctx); err != nil {
			_ = st.terminate()
			s.forget(st)
			return nil, wrapErr(op, err)
		}
	}
	return st, nil
}

// IngestBatchOffset queues a non-empty batch and returns its logical offset.
// Queue batches in a loop, then call Flush. The caller retains the batch.
func (s *ArrowStream) IngestBatchOffset(batch arrow.RecordBatch) (int64, error) {
	return s.IngestBatchOffsetContext(context.Background(), batch)
}

// IngestBatchOffsetContext is IngestBatchOffset with caller context.
func (s *ArrowStream) IngestBatchOffsetContext(ctx context.Context, batch arrow.RecordBatch) (int64, error) {
	offset, err := s.core.IngestRecordBatch(ctx, batch)
	return offset, wrapErr("IngestBatchOffset", err)
}

// IngestIPCOffset queues one Arrow IPC stream containing one non-empty batch.
// Queue batches in a loop, then call Flush. The SDK does not retain data.
func (s *ArrowStream) IngestIPCOffset(data []byte) (int64, error) {
	return s.IngestIPCOffsetContext(context.Background(), data)
}

// IngestIPCOffsetContext is IngestIPCOffset with caller context.
func (s *ArrowStream) IngestIPCOffsetContext(ctx context.Context, data []byte) (int64, error) {
	offset, err := s.core.IngestIPC(ctx, data)
	return offset, wrapErr("IngestIPCOffset", err)
}

// Flush waits for all previously queued batches to become durable.
func (s *ArrowStream) Flush() error { return s.FlushContext(context.Background()) }

// FlushContext is Flush with caller context.
func (s *ArrowStream) FlushContext(ctx context.Context) error {
	return wrapErr("Flush", s.core.Flush(ctx))
}

// WaitForOffset waits until an offset is durable. Prefer Flush for bulk writes.
func (s *ArrowStream) WaitForOffset(offset int64) error {
	return s.WaitForOffsetContext(context.Background(), offset)
}

// WaitForOffsetContext is WaitForOffset with caller context.
func (s *ArrowStream) WaitForOffsetContext(ctx context.Context, offset int64) error {
	return wrapErr("WaitForOffset", s.core.WaitForOffset(ctx, offset))
}

// GetUnackedIPC returns standalone IPC streams for batches not yet durable.
// Call after Close, Abort, or terminal failure. Partial batches contain only the
// unacknowledged rows. Repeated calls return independent copies for replay.
func (s *ArrowStream) GetUnackedIPC() ([][]byte, error) {
	batches, err := s.core.GetUnackedIPC()
	if errors.Is(err, stream.ErrStreamStillActive) {
		return nil, &Error{Op: "GetUnackedIPC", cause: err, retryable: false}
	}
	return batches, wrapErr("GetUnackedIPC", err)
}

func (s *ArrowStream) closeConn() error {
	if s.conn == nil {
		return nil
	}
	s.connOnce.Do(func() { s.connErr = s.conn.Close() })
	return s.connErr
}

// Close flushes and closes the stream. It is idempotent.
func (s *ArrowStream) Close() error {
	err := errors.Join(s.core.Close(), s.closeConn())
	s.sdk.forget(s)
	return wrapErr("Close", err)
}

// Abort closes without waiting for durability. Retrieve remaining rows with
// GetUnackedIPC. It is idempotent and shares its result with Close.
func (s *ArrowStream) Abort() error {
	err := s.terminate()
	s.sdk.forget(s)
	return wrapErr("Abort", err)
}

func (s *ArrowStream) terminate() error { return errors.Join(s.core.Terminate(), s.closeConn()) }

// IsClosed reports whether the stream is closed or has failed terminally.
func (s *ArrowStream) IsClosed() bool { return s.core.IsClosed() }

// ID returns the client-generated stream identifier.
func (s *ArrowStream) ID() string { return s.core.ID() }

// ServerID returns an empty string before the first open and "flight-stream"
// afterward. Flight does not provide a server-assigned stream identifier.
func (s *ArrowStream) ServerID() string { return s.core.ServerID() }
