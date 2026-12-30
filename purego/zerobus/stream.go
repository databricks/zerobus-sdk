package zerobus

import (
	"context"
	"errors"
	"io"
	"sync"

	"github.com/databricks/zerobus-sdk/purego/internal/dynamicproto"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
	"github.com/databricks/zerobus-sdk/purego/internal/zerobuspb"
)

// Stream is an open ingestion stream.
// Use ingest methods to queue records, then Flush/WaitForOffset to confirm.
type Stream struct {
	core                    *stream.CoreStream[*zerobuspb.EphemeralStreamRequest, *zerobuspb.EphemeralStreamResponse]
	recordType              zerobuspb.RecordType
	jsonConverter           *dynamicproto.Converter
	jsonConverterErr        error
	conversionGate          chan struct{}
	maxBatchRecords         int
	maxBufferedPayloadBytes int64
	streamConn              io.Closer
	connCloseOnce           sync.Once
	connCloseErr            error
	// sdk is the SDK that created this stream. Close deregisters from it so a
	// long-lived SDK does not retain streams the caller has already closed.
	sdk *SDK
}

// IngestRecordOffset queues one record and returns its logical offset.
// It blocks only on backpressure and returns -1 on error.
//
// record is the raw record payload: serialized protobuf bytes for a proto
// stream, or UTF-8 JSON bytes for a JSON stream.
//
// For throughput, queue records in a loop and call Flush once.
func (s *Stream) IngestRecordOffset(record []byte) (int64, error) {
	return s.IngestRecordOffsetContext(context.Background(), record)
}

// IngestRecordOffsetContext is IngestRecordOffset with caller context.
func (s *Stream) IngestRecordOffsetContext(ctx context.Context, record []byte) (int64, error) {
	off, err := s.core.Ingest(ctx, record)
	return off, wrapErr("IngestRecordOffset", err)
}

// IngestRecordsOffset queues records as one batch and returns its logical offset.
// Empty batch returns -1 with nil error; failures return -1 with error.
//
// Prefer this in hot paths to reduce overhead.
func (s *Stream) IngestRecordsOffset(records [][]byte) (int64, error) {
	return s.IngestRecordsOffsetContext(context.Background(), records)
}

// IngestRecordsOffsetContext is IngestRecordsOffset with caller context.
func (s *Stream) IngestRecordsOffsetContext(ctx context.Context, records [][]byte) (int64, error) {
	off, err := s.core.IngestBatch(ctx, records)
	return off, wrapErr("IngestRecordsOffset", err)
}

// Flush waits until all queued records are acknowledged or the stream fails.
func (s *Stream) Flush() error {
	return wrapErr("Flush", s.core.Flush(context.Background()))
}

// FlushContext is Flush with caller context.
func (s *Stream) FlushContext(ctx context.Context) error {
	return wrapErr("Flush", s.core.Flush(ctx))
}

// WaitForOffset waits until offset is acknowledged or the stream fails.
// Prefer Flush for bulk durability checks.
func (s *Stream) WaitForOffset(offset int64) error {
	return wrapErr("WaitForOffset", s.core.WaitForOffset(context.Background(), offset))
}

// WaitForOffsetContext is WaitForOffset with caller context.
func (s *Stream) WaitForOffsetContext(ctx context.Context, offset int64) error {
	return wrapErr("WaitForOffset", s.core.WaitForOffset(ctx, offset))
}

// GetUnackedRecords returns queued records that were never acknowledged.
// Call only after Close, Abort or a terminal failure; on an active stream it
// returns an error. A record that is not acknowledged may still be durable, so a
// replay is at-least-once.
func (s *Stream) GetUnackedRecords() ([][]byte, error) {
	recs, err := s.core.GetUnacked()
	return recs, wrapErr("GetUnackedRecords", err)
}

// GetUnackedBatches returns unacknowledged records grouped for replay: one group
// per ingest call, minus any prefix already made durable.
// Call only after Close, Abort or a terminal failure; on an active stream it
// returns an error. A record that is not acknowledged may still be durable, so a
// replay is at-least-once.
func (s *Stream) GetUnackedBatches() ([][][]byte, error) {
	batches, err := s.core.GetUnackedBatches()
	return batches, wrapErr("GetUnackedBatches", err)
}

// Close flushes queued records, tears down the stream, and releases resources.
// The flush waits at most the flush timeout (WithFlushTimeout, default 5
// minutes). If it fails, Close still tears the stream down, returns the flush
// error, and the records that were not acknowledged stay available from
// GetUnackedRecords. A flush timeout is not an error of Close when the
// teardown acknowledges every record. If the recorded flush timeout from a
// Flush or WaitForOffset is for the last ingested record, no acknowledgment
// arrived since, and the stream has not failed, Close returns that error without
// waiting again. A wait ended by your context, as in FlushContext, neither
// records nor clears a flush timeout. Close reuses an earlier timeout under
// those conditions; otherwise it waits up to the flush timeout. If Abort
// stopped the stream before every record was acknowledged, Close returns an
// error that matches ErrAborted (errors.Is), or the stream failure if the
// stream failed. It is idempotent: otherwise every call returns the result of
// the first.
func (s *Stream) Close() error {
	err := errors.Join(s.core.Close(), s.closeStreamConn())
	s.deregister()
	return wrapErr("Close", err)
}

// Abort stops the stream without a flush and releases its resources. It does
// not wait for acknowledgments, but the teardown can take up to about 1 s.
// Records that were not acknowledged stay available from GetUnackedRecords and
// GetUnackedBatches, and are reported to the AckCallback's OnError. Use it after
// a failed Flush to get the records for a replay, or to stop fast at shutdown.
//
// If a Close is still waiting for its flush, that Close stops waiting. Both
// calls then return nil if every record is acknowledged by the end of the
// teardown, also when the stream fails after the Abort. Otherwise they return
// the stream failure, or an error that matches ErrAborted (errors.Is) if the
// stream did not fail. In other cases Abort returns the result of the first
// Close or Abort: a terminal stream failure, a flush error of an earlier
// Close, or nil. It is idempotent and safe to call concurrently with Close and
// from an AckCallback.
func (s *Stream) Abort() error {
	err := errors.Join(s.core.Terminate(), s.closeStreamConn())
	s.deregister()
	return wrapErr("Abort", err)
}

// terminate tears down the stream without a final flush, for a stream the SDK
// never handed to the caller.
func (s *Stream) terminate() error {
	return wrapErr("Close", errors.Join(s.core.Terminate(), s.closeStreamConn()))
}

func (s *Stream) deregister() {
	if s.sdk != nil {
		s.sdk.forget(s)
	}
}

func (s *Stream) closeStreamConn() error {
	if s.streamConn == nil {
		return nil
	}
	s.connCloseOnce.Do(func() {
		s.connCloseErr = s.streamConn.Close()
	})
	return s.connCloseErr
}

// IsClosed reports whether the stream has been closed or has failed terminally.
func (s *Stream) IsClosed() bool {
	return s.core.IsClosed()
}

// ID returns the client-generated stream identifier.
func (s *Stream) ID() string {
	return s.core.ID()
}

// ServerID returns the server-assigned identifier for the latest connection.
func (s *Stream) ServerID() string {
	return s.core.ServerID()
}
