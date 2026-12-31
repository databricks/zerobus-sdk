//go:build zerobus_arrow

package zerobus

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/databricks/zerobus-sdk/purego/internal/arrowproto"
	"github.com/databricks/zerobus-sdk/purego/internal/auth"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// ArrowCompression selects Arrow IPC buffer compression. It is a Beta API.
type ArrowCompression uint8

const (
	// ArrowCompressionZstd is the default.
	ArrowCompressionZstd ArrowCompression = iota
	// ArrowCompressionLZ4 uses LZ4 frame compression.
	ArrowCompressionLZ4
	// ArrowCompressionNone sends uncompressed IPC buffers.
	ArrowCompressionNone
)

// WithArrowCompression selects Arrow IPC buffer compression. It is Beta and
// applies only to CreateArrowStream and CreateArrowStreamWithProvider.
func WithArrowCompression(compression ArrowCompression) StreamOption {
	return func(c *streamConfig) {
		c.arrowCompression = uint8(compression)
		c.arrowCompressionSet = true
	}
}

func arrowStreamConfig(opts []StreamOption) (stream.Config, arrowproto.Options, bool, AckCallback, error) {
	sc := defaultStreamConfig()
	sc.cfg.MaxInflight = 1000
	for _, opt := range opts {
		if opt != nil {
			opt(&sc)
		}
	}
	if names := slices.Compact(slices.Sorted(slices.Values(sc.unsupportedArrowOptions))); len(names) > 0 {
		verb := "is"
		if len(names) > 1 {
			verb = "are"
		}
		return sc.cfg, arrowproto.Options{}, false, nil,
			fmt.Errorf("%s %s not supported for Arrow streams", strings.Join(names, ", "), verb)
	}
	if sc.cfg.MaxInflight <= 0 {
		sc.cfg.MaxInflight = 1000
	}
	if sc.cfg.MaxPayloadBytes > 0 && sc.cfg.MaxPayloadBytes < arrowproto.MinimumPayloadBytes {
		return sc.cfg, arrowproto.Options{}, false, nil,
			fmt.Errorf("WithMaxPayloadBytes must be at least %d for Arrow streams", arrowproto.MinimumPayloadBytes)
	}
	if sc.cfg.MaxBufferedPayloadBytes > 0 && sc.cfg.MaxBufferedPayloadBytes < arrowproto.MinimumBufferedPayloadBytes {
		return sc.cfg, arrowproto.Options{}, false, nil,
			fmt.Errorf("WithMaxBufferedPayloadBytes must be at least %d for Arrow streams", arrowproto.MinimumBufferedPayloadBytes)
	}

	options := arrowproto.Options{Compression: arrowproto.CompressionZstd}
	if sc.arrowCompressionSet {
		switch ArrowCompression(sc.arrowCompression) {
		case ArrowCompressionZstd:
		case ArrowCompressionLZ4:
			options.Compression = arrowproto.CompressionLZ4
		case ArrowCompressionNone:
			options.Compression = arrowproto.CompressionNone
		default:
			return sc.cfg, options, false, nil,
				fmt.Errorf("WithArrowCompression value is invalid")
		}
	}
	return sc.cfg, options, sc.waitReady, sc.callback, nil
}

// ArrowStream is a Beta Arrow Flight stream, available with zerobus_arrow.
// Its public API uses arrow-go v18 Schema and RecordBatch types. Queue batches
// in a loop, then call Flush. Close releases the stream.
type ArrowStream struct {
	core     *arrowproto.FlightCore
	sdk      *SDK
	conn     io.Closer
	connOnce sync.Once
	connDone chan struct{} // closed when conn.Close returns
	connErr  error
}

// CreateArrowStream opens a Beta OAuth-authenticated Arrow stream. Creation
// runs in the background unless WithWaitForReady is set. The schema must match
// every submitted batch. WithJSON, WithProto, and WithMaxBatchRecords are
// rejected. See the Stream open section in README.md for details.
func (s *SDK) CreateArrowStream(ctx context.Context, tableName, clientID, clientSecret string, schema *arrow.Schema, opts ...StreamOption) (*ArrowStream, error) {
	const op = "CreateArrowStream"
	authOpts := []auth.OAuthOption{auth.WithSharedTokenCache(s.tokenCache)}
	if s.httpClient != nil {
		authOpts = append(authOpts, auth.WithHTTPClient(s.httpClient))
	}
	provider, err := auth.NewOAuthHeadersProvider(clientID, clientSecret, s.zerobusEndpoint, s.ucEndpoint, authOpts...)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	return s.createArrowStream(ctx, op, tableName, provider, schema, opts...)
}

// CreateArrowStreamWithProvider opens a Beta Arrow stream with custom headers.
// WithJSON, WithProto, and WithMaxBatchRecords are rejected. See the Stream
// open section in README.md for creation context behavior.
func (s *SDK) CreateArrowStreamWithProvider(ctx context.Context, tableName string, provider HeadersProvider, schema *arrow.Schema, opts ...StreamOption) (*ArrowStream, error) {
	const op = "CreateArrowStreamWithProvider"
	if provider == nil {
		return nil, &Error{Op: op, cause: fmt.Errorf("headers provider is required"), retryable: false}
	}
	return s.createArrowStream(ctx, op, tableName, provider, schema, opts...)
}

func (s *SDK) createArrowStream(ctx context.Context, op, tableName string, provider HeadersProvider, schema *arrow.Schema, opts ...StreamOption) (*ArrowStream, error) {
	if strings.TrimSpace(tableName) == "" {
		return nil, &Error{Op: op, cause: fmt.Errorf("table name is required"), retryable: false}
	}
	cfg, arrowOpts, wait, callback, err := arrowStreamConfig(opts)
	if err != nil {
		return nil, &Error{Op: op, cause: err, retryable: false}
	}
	if schema == nil {
		return nil, &Error{Op: op, cause: fmt.Errorf("schema is required"), retryable: false}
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
	st := &ArrowStream{core: core, sdk: s, conn: closer, connDone: make(chan struct{})}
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
// An empty batch returns an error. Queue batches in a loop, then call Flush.
// The caller retains the batch.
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
	if offset < 0 {
		return &Error{Op: "WaitForOffset", cause: fmt.Errorf("offset %d is negative; offsets start at 0", offset), retryable: false}
	}
	return wrapErr("WaitForOffset", s.core.WaitForOffset(ctx, offset))
}

// GetUnackedBatches returns standalone IPC streams for batches not acknowledged.
// Call after Close, Abort, or terminal failure. After a terminal failure, the
// call waits for the failed stream's teardown to end. Partial batches contain
// only the unacknowledged rows. Repeated calls return independent copies for
// replay.
// Replay can duplicate a batch whose ack was lost.
func (s *ArrowStream) GetUnackedBatches() ([][]byte, error) {
	batches, err := s.core.GetUnackedBatches()
	if errors.Is(err, stream.ErrStreamStillActive) {
		return nil, &Error{Op: "GetUnackedBatches", cause: err, retryable: false}
	}
	return batches, wrapErr("GetUnackedBatches", err)
}

// closeConn closes the dedicated connection once. The first caller closes it.
// A later caller waits for that close until ctx ends; finished is false when
// ctx ended first.
func (s *ArrowStream) closeConn(ctx context.Context) (finished bool, err error) {
	if s.conn == nil {
		return true, nil
	}
	first := false
	s.connOnce.Do(func() { first = true })
	if first {
		s.connErr = s.conn.Close()
		close(s.connDone)
		return true, s.connErr
	}
	select {
	case <-s.connDone:
		return true, s.connErr
	case <-ctx.Done():
		select {
		case <-s.connDone:
			return true, s.connErr
		default:
			return false, ctx.Err()
		}
	}
}

// Close flushes and closes the stream. It is idempotent.
func (s *ArrowStream) Close() error { return s.CloseContext(context.Background()) }

// CloseContext bounds the final flush wait with ctx, then tears down the stream.
// If ctx ends first, it returns the context error unless all batches become
// durable during teardown. GetUnackedBatches returns batches not acknowledged.
// Replay can duplicate a batch whose ack was lost. Later Close or CloseContext
// calls return the first close result. A CloseContext during another close
// returns the ctx error if ctx ends before that close finishes.
func (s *ArrowStream) CloseContext(ctx context.Context) error {
	coreErr := s.core.CloseContext(ctx)
	if !s.core.CloseFinished() {
		return wrapErr("Close", coreErr) // the running close closes the connection
	}
	finished, connErr := s.closeConn(ctx)
	if !finished {
		return wrapErr("Close", connErr) // the running close closes the connection
	}
	s.sdk.forget(s)
	return wrapErr("Close", errors.Join(coreErr, connErr))
}

// Abort closes without waiting for durability. Retrieve remaining rows with
// GetUnackedBatches. It is idempotent and shares its result with Close.
func (s *ArrowStream) Abort() error {
	err := s.terminate()
	s.sdk.forget(s)
	return wrapErr("Abort", err)
}

func (s *ArrowStream) terminate() error {
	coreErr := s.core.Terminate()
	_, connErr := s.closeConn(context.Background())
	return errors.Join(coreErr, connErr)
}

// IsClosed reports whether the stream is closed or has failed terminally.
func (s *ArrowStream) IsClosed() bool { return s.core.IsClosed() }

// ID returns the client-generated stream identifier.
func (s *ArrowStream) ID() string { return s.core.ID() }
