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
	// closeOnce picks the one caller of CloseContext or terminate that owns
	// teardown. closeDone is closed when that owner has finished; connErr is
	// the error from closing streamConn.
	closeOnce sync.Once
	closeDone chan struct{}
	connErr   error
	// sdk is the SDK that created this stream. Close deregisters from it so a
	// long-lived SDK does not retain streams the caller has already closed.
	sdk *SDK
}

// IngestRecordOffset queues one record and returns its logical offset.
// It blocks only on backpressure and returns -1 on error.
//
// Build record with ProtoRecord for a WithProto stream or JSONRecord for a
// WithJSON stream. A record of the other encoding, or the zero Record, returns
// a non-retryable error and is not queued.
//
// For throughput, queue records in a loop and call Flush once.
func (s *Stream) IngestRecordOffset(record Record) (int64, error) {
	return s.IngestRecordOffsetContext(context.Background(), record)
}

// IngestRecordOffsetContext is IngestRecordOffset with caller context.
func (s *Stream) IngestRecordOffsetContext(ctx context.Context, record Record) (int64, error) {
	if err := s.checkRecordKind("IngestRecordOffset", record.kind); err != nil {
		return -1, err
	}
	off, err := s.core.Ingest(ctx, record.data)
	return off, wrapErr("IngestRecordOffset", err)
}

// IngestRecordsOffset queues records as one batch. It is
// IngestRecordsOffsetContext with a background context.
func (s *Stream) IngestRecordsOffset(batch Batch) (int64, bool, error) {
	return s.IngestRecordsOffsetContext(context.Background(), batch)
}

// IngestRecordsOffsetContext queues records as one batch and returns its
// logical offset. The batch occupies one offset, and the server acknowledges
// it as a unit.
//
// Build batch with ProtoBatch for a WithProto stream or JSONBatch for a
// WithJSON stream. A batch of the other encoding, or the zero Batch, returns a
// non-retryable error and is not queued.
//
// The bool reports whether a batch was queued. An empty batch returns
// (-1, false, nil). A failed ingest returns (-1, false, err). Otherwise the
// result is (offset, true, nil).
//
// Prefer this in hot paths to reduce overhead.
func (s *Stream) IngestRecordsOffsetContext(ctx context.Context, batch Batch) (int64, bool, error) {
	if err := s.checkRecordKind("IngestRecordsOffset", batch.kind); err != nil {
		return -1, false, err
	}
	off, err := s.core.IngestBatch(ctx, batch.records)
	return batchOffsetResult("IngestRecordsOffset", off, err)
}

// Flush waits until all queued records are acknowledged or the stream fails.
func (s *Stream) Flush() error {
	return wrapErr("Flush", s.core.Flush(context.Background()))
}

// FlushContext is Flush with caller context.
func (s *Stream) FlushContext(ctx context.Context) error {
	return wrapErr("Flush", s.core.Flush(ctx))
}

// WaitForOffset waits until offset is acknowledged or the stream fails. It is
// WaitForOffsetContext with a background context.
func (s *Stream) WaitForOffset(offset int64) error {
	return s.WaitForOffsetContext(context.Background(), offset)
}

// WaitForOffsetContext waits until offset is acknowledged or the stream fails.
// Prefer FlushContext for bulk durability checks.
//
// A negative offset, such as the -1 of an empty batch, has nothing to wait
// for: the call returns nil at once. Check the ok result of
// IngestRecordsOffsetContext to know whether a batch was queued.
func (s *Stream) WaitForOffsetContext(ctx context.Context, offset int64) error {
	return wrapErr("WaitForOffset", s.core.WaitForOffset(ctx, offset))
}

// GetUnackedRecords returns queued records that were never acknowledged.
// Replay can duplicate a record if its acknowledgement was lost. Call only after
// stream close or terminal failure.
func (s *Stream) GetUnackedRecords() ([][]byte, error) {
	recs, err := s.core.GetUnacked()
	return recs, wrapErr("GetUnackedRecords", err)
}

// GetUnackedBatches returns unacknowledged records grouped for replay: one group
// per ingest call, minus any prefix already acknowledged. Replay can duplicate a
// record if its acknowledgement was lost. Call only after stream close or
// terminal failure.
func (s *Stream) GetUnackedBatches() ([][][]byte, error) {
	batches, err := s.core.GetUnackedBatches()
	return batches, wrapErr("GetUnackedBatches", err)
}

// Close flushes queued records, tears down the stream, and releases resources.
// It is CloseContext with a background context and is idempotent.
func (s *Stream) Close() error {
	return s.CloseContext(context.Background())
}

// CloseContext is Close with a ctx that bounds the final flush wait. If ctx
// ends first, teardown still runs: the drain takes up to 500 ms, and closing
// the dedicated connection can take longer. After SDK.Close, Close does not
// flush. Once teardown has ended, every Close returns the same result, whether
// Close or SDK.Close ran teardown: nil when every record was acknowledged, even
// if the stream failed later; else the stream's own failure, with its own
// classification; else a non-retryable error that the records were not
// flushed, which also wraps the ctx error when ctx ended the flush wait.
// Unacknowledged records stay in GetUnackedRecords. Only a stream failure
// recorded before teardown counts: a server status that ends the stream
// during the close drain is not reported. One exception: a close that runs
// during another close returns the ctx error if ctx ends before that close
// finishes, even when every record is already durable.
func (s *Stream) CloseContext(ctx context.Context) error {
	return s.shutdown(ctx, func() error { return s.core.CloseContext(ctx) })
}

// terminate tears down the stream without a final flush (used by SDK.Close).
// A nil core result here only means the stream did not fail, so terminate
// also reports the error from closing the dedicated connection. It runs with
// a background ctx, so shutdown returns only after teardown has set connErr.
func (s *Stream) terminate() error {
	if err := s.shutdown(context.Background(), s.core.Terminate); err != nil {
		return err
	}
	return wrapErr("Close", s.connErr)
}

// shutdown runs teardown once. The first caller owns it: it stops the core
// with stop, then closes the dedicated connection, so a recovery cannot dial a
// new connection after the close. Every other caller waits for the owner or
// for its own ctx, and never closes the connection itself. Every caller then
// asks the stopped core for its result, so all closes follow one rule
// whichever call ran teardown.
func (s *Stream) shutdown(ctx context.Context, stop func() error) error {
	owner := false
	s.closeOnce.Do(func() { owner = true })
	if owner {
		err := stop()
		if s.streamConn != nil {
			s.connErr = s.streamConn.Close()
		}
		if s.sdk != nil {
			s.sdk.forget(s)
		}
		close(s.closeDone)
		return s.withConnErr(err)
	}
	select {
	case <-s.closeDone:
	case <-ctx.Done():
		select {
		case <-s.closeDone:
		default:
			// The owner is still tearing the stream down.
			return wrapErr("Close", ctx.Err())
		}
	}
	return s.withConnErr(stop())
}

// withConnErr wraps the core result of a close and adds the error from
// closing the dedicated connection to a failed result, which keeps its own
// classification. A nil result of Close means every record was acknowledged,
// so the connection error does not turn it into an error.
func (s *Stream) withConnErr(err error) error {
	if err == nil || s.connErr == nil {
		return wrapErr("Close", err)
	}
	return &Error{Op: "Close", cause: errors.Join(err, s.connErr), retryable: Retryable(err)}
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

// batchOffsetResult maps a core batch result to the public (offset, ok, err)
// shape. The core returns -1 for an empty batch and -1 with an error for a
// failed one. Offsets start at 0, so offset >= 0 means a batch was queued.
func batchOffsetResult(op string, offset int64, err error) (int64, bool, error) {
	if err != nil {
		return -1, false, wrapErr(op, err)
	}
	return offset, offset >= 0, nil
}
