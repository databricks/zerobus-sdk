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
