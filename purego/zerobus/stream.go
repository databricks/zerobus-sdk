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
// A negative offset returns a non-retryable error at once. An empty batch
// returns no offset (see IngestRecordsOffsetContext), so there is nothing to
// wait for.
func (s *Stream) WaitForOffsetContext(ctx context.Context, offset int64) error {
	if offset < 0 {
		return negativeOffsetErr("WaitForOffset", offset)
	}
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

// CloseContext is Close with caller context. ctx bounds the final flush wait,
// which otherwise lasts up to the flush timeout. If ctx ends first, teardown
// continues. After teardown, it returns nil only if all admitted records were
// acknowledged and no terminal stream error occurred; otherwise it returns the
// flush or terminal error. Records without an acknowledgement remain available
// from GetUnackedRecords. Replay can duplicate a record if its acknowledgement
// was lost. CloseContext can return up to 500 ms after ctx ends while the stream
// drains. Later Close or CloseContext calls return the first close result. A
// CloseContext that runs while another close is in progress returns the ctx
// error if ctx ends before that close finishes.
func (s *Stream) CloseContext(ctx context.Context) error {
	coreErr := s.core.CloseContext(ctx)
	if !s.core.CloseFinished() {
		// Another close is still tearing the stream down; it closes the
		// connection when it ends.
		return wrapErr("Close", coreErr)
	}
	err := errors.Join(coreErr, s.closeStreamConn())
	if s.sdk != nil {
		s.sdk.forget(s)
	}
	return wrapErr("Close", err)
}

// terminate tears down the stream without a final flush (used by SDK.Close).
func (s *Stream) terminate() error {
	return wrapErr("Close", errors.Join(s.core.Terminate(), s.closeStreamConn()))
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

// batchOffsetResult maps a core batch result to the public (offset, ok, err)
// shape. The core returns -1 for an empty batch and -1 with an error for a
// failed one. Offsets start at 0, so offset >= 0 means a batch was queued.
func batchOffsetResult(op string, offset int64, err error) (int64, bool, error) {
	if err != nil {
		return -1, false, wrapErr(op, err)
	}
	return offset, offset >= 0, nil
}
