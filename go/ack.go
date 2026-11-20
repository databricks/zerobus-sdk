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
// OnAck is called once per ingest call, with the offset that call returned (one
// call for a whole batch). Acks are delivered in offset order, so an ack for
// offset N confirms every earlier offset too. OnError is called with the
// offset of a record or batch that failed and the error text; the same error
// also surfaces from Flush, WaitForOffset or a later ingest.
//
// Callbacks run one at a time on an SDK background thread, not on the
// goroutine that created the stream, so the implementation must be safe for
// concurrent use with your own code. Keep them short and hand longer work to a
// goroutine: a slow or blocking callback holds an SDK background thread, so it
// delays the callbacks after it and can delay Flush and Close too. Close also
// waits for pending callbacks for up to
// StreamConfigurationOptions.CallbackMaxWaitTimeMs. Do not call methods of the
// same stream from a callback.
//
// A panic in a callback is recovered and logged; later callbacks still run.
// Once Close returns, no new callback starts; one already running may still
// finish.
//
// After the stream fails, some OnError calls may not arrive: a Close that runs
// before they are delivered drops them. Use the error from Flush and
// GetUnackedRecords as the source of truth for which records failed.
type AckCallback interface {
	// OnAck is called when the server acknowledges the records up to offset.
	OnAck(offset int64)
	// OnError is called when the record or batch at offset fails.
	OnError(offset int64, message string)
}
