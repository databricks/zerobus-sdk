package zerobus

// RecordAck represents an acknowledgment for an ingested record.
// Call Await() to wait for server acknowledgment of the record.
//
// Deprecated: This API is maintained for backwards compatibility.
// Use IngestRecordOffset() instead for a simpler API that returns the offset directly.
type RecordAck struct {
	// The stream, not its native pointer: holding the stream keeps it from
	// being finalized, and a closed stream is reported instead of reused.
	stream *ZerobusStream
	offset int64
	err    error
}

// Await waits for the server to acknowledge the record at this offset.
// This method blocks until the server confirms the record has been durably written.
// After the stream is closed, Await returns a closed-stream error.
//
// Deprecated: This API is maintained for backwards compatibility.
// Use IngestRecordOffset() followed by stream.WaitForOffset() for more explicit control.
//
// Example:
//
//	ack, _ := stream.IngestRecord(data)
//	offset, err := ack.Await()  // Blocks until server acknowledges
func (a *RecordAck) Await() (int64, error) {
	if a.err != nil {
		return -1, a.err
	}

	// A zero-value RecordAck has no stream. Report it, as the native wait did
	// when RecordAck held a nil pointer, instead of dereferencing nil.
	if a.stream == nil {
		return -1, &ZerobusError{Message: "RecordAck has no stream", IsRetryable: false}
	}

	// Wait for server acknowledgment
	if err := a.stream.WaitForOffset(a.offset); err != nil {
		return -1, err
	}

	return a.offset, nil
}

// Offset returns the offset for the ingested record without waiting for acknowledgment.
// The offset is available immediately after the record is queued.
func (a *RecordAck) Offset() (int64, error) {
	return a.offset, a.err
}

// AckCallback receives acknowledgments for records ingested on a stream
// (Beta). Set it on StreamConfigurationOptions.AckCallback.
//
// OnAck is called once for each ingest call that queued records, including the
// Nowait variants, with that call's offset (one call for a whole batch). Empty
// batches and failed ingest calls get none. Acks are delivered in offset order,
// so an ack for offset N confirms every earlier offset too.
//
// OnError is called only when the stream fails: once for each record or batch
// still pending, all with the same error, a *ZerobusError with the SDK's
// message. Its IsRetryable is always false, because the callback carries no
// classification; the error from Flush has the real one. The stream has
// failed; call GetUnackedRecords before Close, then send the records on a new
// stream. After a failure, some OnError calls may not arrive, so use the error
// from Flush and GetUnackedRecords as the source of truth for which records
// failed.
//
// Flush can return before the last OnAck has run. Close waits for pending
// callbacks, for up to StreamConfigurationOptions.CallbackMaxWaitTimeMs, so read
// state that your callbacks update after Close returns. If a callback still runs
// then, Close returns, and the SDK frees the native stream once that callback
// returns; if the callback never returns, the native stream is never freed. No
// callback starts after Close returns. After a failure, Close does not wait, and
// some OnAck and OnError calls may not arrive, whatever CallbackMaxWaitTimeMs is.
//
// Callbacks run on the SDK's shared background threads, not on the goroutine
// that created the stream, so the implementation must be safe for concurrent
// use with your own code. One stream's callbacks run one at a time; a callback
// shared by several streams can run concurrently, and offsets are per stream,
// so use one callback value per stream to tell them apart. Keep them short and
// hand longer work to a goroutine: a slow callback holds a shared thread and
// can delay Flush, Close and other streams' work.
//
// From a callback, call only IngestRecordNowait or IngestRecordsNowait. Other
// stream and SDK methods, such as CreateStream, are not supported there: they
// can block on the SDK's thread. Do not rely on any call returning an error
// from a callback. Do not call Close from a callback: it frees
// the stream without a flush, so its unacked records are lost, and it blocks
// the SDK thread until calls that other goroutines are running on the stream
// return (a Flush can take up to FlushTimeoutMs). If another goroutine is in
// Close at the same time, the callback's Close returns nil at once. Hand
// recovery work, such as a resend or a new stream, to another goroutine.
//
// A panic in a callback is recovered and logged with its offset; later
// callbacks still run.
type AckCallback interface {
	// OnAck is called when the server acknowledges the records up to offset.
	OnAck(offset int64)
	// OnError is called for each pending record or batch when the stream fails.
	OnError(offset int64, err error)
}
