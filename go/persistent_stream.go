package zerobus

import (
	"runtime"
	"sync/atomic"
	"unsafe"
)

// ZerobusPersistentStream is a durable ingestion stream (Eos). The server records
// the stream's identity and committed offset, so a stream survives a process
// restart.
//
// Beta: this API can change in a minor release.
//
// Save StreamID() and reconnect with ResumePersistentStream, even from a new
// process. The resumed stream numbers its offsets from ResumeWatermark()+1.
// Replay only the records above the watermark. Ingesting a record that the
// server already committed writes it again.
//
// Ingest in a loop, then call Flush() once to confirm the batch. Calling
// WaitForOffset() after every record limits throughput to one record per
// round-trip.
//
// Only JSON and Protocol Buffer records are supported. Avro is not.
type ZerobusPersistentStream struct {
	ptr unsafe.Pointer
	// ackKey is the stream's ackCallbackRegistry key, or 0 without a callback.
	ackKey uint64
	// closed is set by Close. ptr is never cleared, so an AckCallback that
	// calls Close while another Close runs reads it without a race.
	closed atomic.Bool

	streamID           string
	resumeWatermark    int64
	hasResumeWatermark bool
}

// live reports whether the stream has a native handle and Close has not started.
func (st *ZerobusPersistentStream) live() bool {
	return st.ptr != nil && !st.closed.Load()
}

// newPersistentStream wraps an open native persistent stream. It captures the
// stream ID and resume watermark, and sets the finalizer that closes the stream.
// ackKey is the stream's ackCallbackRegistry key, or 0 without a callback.
func newPersistentStream(ptr unsafe.Pointer, ackKey uint64) *ZerobusPersistentStream {
	stream := &ZerobusPersistentStream{ptr: ptr, ackKey: ackKey, streamID: persistentStreamID(ptr)}
	stream.resumeWatermark, stream.hasResumeWatermark = persistentResumeWatermark(ptr)

	runtime.SetFinalizer(stream, func(st *ZerobusPersistentStream) {
		st.Close()
	})
	return stream
}

// CreatePersistentStream opens a new persistent stream with OAuth client credentials.
//
// The server assigns the stream ID. Read it with StreamID() and save it to
// resume the stream later. Creating a stream fails if the server returns no
// stream ID.
//
// Parameters:
//   - tableProps: Table properties, including the protobuf descriptor for Protocol Buffer records
//   - clientID: OAuth client ID
//   - clientSecret: OAuth client secret
//   - options: Stream configuration options (nil for defaults). Set RecordType to
//     RecordTypeJson for JSON records. StreamPausedMaxWaitTimeMs has no effect on a
//     persistent stream: the SDK ignores it and logs a warning. OffsetIDSeed sets the
//     offset of the first record; see StreamConfigurationOptions.OffsetIDSeed.
//     CreateRetries also bounds ResumePersistentStream, where a retry reuses the
//     stream ID and is safe, so pass resume options without CreateRetries = 0.
//     A retried create is not idempotent: the request carries no client-supplied ID,
//     so a lost response can leave an orphaned stream. Set CreateRetries to 0 to
//     keep the create to one attempt.
//
// Example:
//
//	opts := zerobus.DefaultStreamConfigurationOptions()
//	opts.RecordType = zerobus.RecordTypeJson
//	stream, err := sdk.CreatePersistentStream(
//	    zerobus.TableProperties{TableName: "catalog.schema.table"},
//	    clientID,
//	    clientSecret,
//	    opts,
//	)
//	if err != nil {
//	    log.Fatal(err)
//	}
//	id := stream.StreamID() // save this to resume later
func (s *ZerobusSdk) CreatePersistentStream(
	tableProps TableProperties,
	clientID string,
	clientSecret string,
	options *StreamConfigurationOptions,
) (*ZerobusPersistentStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreatePersistentStream(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		clientID,
		clientSecret,
		nil,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}
	return newPersistentStream(ptr, ackKey), nil
}

// ResumePersistentStream reconnects to a persistent stream created earlier.
//
// The resumed stream continues at the committed offset plus one. See
// ZerobusPersistentStream.ResumeWatermark. The table and record format must
// match the original stream.
//
// Parameters:
//   - tableProps: Table properties, as used when the stream was created
//   - streamID: The stream ID from ZerobusPersistentStream.StreamID; must not be empty
//   - clientID: OAuth client ID
//   - clientSecret: OAuth client secret
//   - options: Stream configuration options (nil for defaults). OffsetIDSeed must be
//     nil: a resumed stream continues at its committed offset, and a set value fails.
//     CreateRetries also bounds resume retries; each retry reuses the stream ID and is
//     safe, so pass resume options without CreateRetries = 0.
//
// Example:
//
//	stream, err := sdk.ResumePersistentStream(
//	    zerobus.TableProperties{TableName: "catalog.schema.table"},
//	    savedID,
//	    clientID,
//	    clientSecret,
//	    opts,
//	)
//	// Replay only the records above stream.ResumeWatermark().
func (s *ZerobusSdk) ResumePersistentStream(
	tableProps TableProperties,
	streamID string,
	clientID string,
	clientSecret string,
	options *StreamConfigurationOptions,
) (*ZerobusPersistentStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreatePersistentStream(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		clientID,
		clientSecret,
		&streamID,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}
	return newPersistentStream(ptr, ackKey), nil
}

// CreatePersistentStreamWithHeadersProvider opens a new persistent stream with a
// custom headers provider. See CreatePersistentStream for the parameters and the
// stream ID.
//
// The SDK owns the provider for the stream's lifetime, as described on
// HeadersProvider.
func (s *ZerobusSdk) CreatePersistentStreamWithHeadersProvider(
	tableProps TableProperties,
	headersProvider HeadersProvider,
	options *StreamConfigurationOptions,
) (*ZerobusPersistentStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreatePersistentStreamWithHeadersProvider(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		headersProvider,
		nil,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}
	return newPersistentStream(ptr, ackKey), nil
}

// ResumePersistentStreamWithHeadersProvider reconnects to a persistent stream
// with a custom headers provider. See ResumePersistentStream for the parameters
// and the resume behavior.
func (s *ZerobusSdk) ResumePersistentStreamWithHeadersProvider(
	tableProps TableProperties,
	streamID string,
	headersProvider HeadersProvider,
	options *StreamConfigurationOptions,
) (*ZerobusPersistentStream, error) {
	if s.ptr == nil {
		return nil, &ZerobusError{Message: "SDK has been freed", IsRetryable: false}
	}

	// Register before the native create, so no ack can arrive unregistered.
	ackKey := ackCallbacks.register(ackCallbackFromOptions(options))
	ptr, err := sdkCreatePersistentStreamWithHeadersProvider(
		s.ptr,
		tableProps.TableName,
		tableProps.DescriptorProto,
		headersProvider,
		&streamID,
		options,
		ackKey,
	)
	// The FFI borrows the SDK for the whole call; keep the finalizer from freeing it.
	runtime.KeepAlive(s)
	if err != nil {
		ackCallbacks.remove(ackKey)
		return nil, err
	}
	return newPersistentStream(ptr, ackKey), nil
}

// StreamID returns the durable stream ID. Save it to resume the stream with
// ResumePersistentStream. The value is captured when the stream opens.
func (st *ZerobusPersistentStream) StreamID() string {
	return st.streamID
}

// ResumeWatermark returns the last offset before this stream's first new offset,
// and whether one exists. On a resume it is the committed offset when the stream
// opened. On a
// create with OffsetIDSeed above 0 it is OffsetIDSeed - 1, also on a resume
// before the first commit of that stream. Otherwise the bool is false. A stream
// with watermark W assigns offsets starting at W+1. The value does not change as
// records are acknowledged.
func (st *ZerobusPersistentStream) ResumeWatermark() (int64, bool) {
	return st.resumeWatermark, st.hasResumeWatermark
}

// IngestRecordOffset ingests a record and returns its logical offset once queued.
// It does not wait for the server acknowledgment. Call Flush or WaitForOffset to
// confirm durability.
//
// The payload is a []byte for a Protocol Buffer record, or a string for a JSON
// record. A record that the server already committed is written again.
//
// Example:
//
//	for _, r := range records {
//	    if _, err := stream.IngestRecordOffset(r); err != nil {
//	        log.Fatal(err)
//	    }
//	}
//	if err := stream.Flush(); err != nil {
//	    log.Fatal(err)
//	}
func (st *ZerobusPersistentStream) IngestRecordOffset(payload interface{}) (int64, error) {
	if !st.live() {
		return -1, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}

	var offset int64
	var err error

	switch v := payload.(type) {
	case []byte:
		offset, err = persistentIngestProtoRecord(st.ptr, v)
	case string:
		offset, err = persistentIngestJSONRecord(st.ptr, v)
	default:
		return -1, &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)

	if err != nil {
		return -1, err
	}
	return offset, nil
}

// IngestRecordsOffset ingests a batch of records and returns the batch's logical
// offset. The server assigns one offset to the whole batch. All records must
// have the same type: all []byte, or all string. An empty batch returns -1 and no
// error.
func (st *ZerobusPersistentStream) IngestRecordsOffset(records []interface{}) (int64, error) {
	if !st.live() {
		return -1, &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}

	if len(records) == 0 {
		return -1, nil
	}

	switch records[0].(type) {
	case []byte:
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
		offset, err := persistentIngestProtoRecords(st.ptr, byteRecords)
		runtime.KeepAlive(st)
		return offset, err

	case string:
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
		offset, err := persistentIngestJSONRecords(st.ptr, stringRecords)
		runtime.KeepAlive(st)
		return offset, err

	default:
		return -1, &ZerobusError{
			Message:     "Invalid payload type: must be []byte or string",
			IsRetryable: false,
		}
	}
}

// WaitForOffset blocks until the server acknowledges the record at offset.
// Acks are ordered, so waiting on the last offset confirms all earlier offsets too.
// Prefer Flush for bulk durability.
func (st *ZerobusPersistentStream) WaitForOffset(offset int64) error {
	if !st.live() {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}

	err := persistentWaitForOffset(st.ptr, offset)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// Flush blocks until every pending record is acknowledged by the server.
//
// Example:
//
//	if err := stream.Flush(); err != nil {
//	    log.Printf("Flush failed: %v", err)
//	}
func (st *ZerobusPersistentStream) Flush() error {
	if !st.live() {
		return &ZerobusError{Message: "Stream has been closed", IsRetryable: false}
	}

	err := persistentFlush(st.ptr)
	// The FFI borrows st.ptr for the whole call; keep the finalizer from closing the stream.
	runtime.KeepAlive(st)
	return err
}

// IsClosed reports whether the stream is closed: Close was called, or a stream
// failure closed it.
func (st *ZerobusPersistentStream) IsClosed() bool {
	if !st.live() {
		return true
	}
	closed := persistentIsClosed(st.ptr)
	runtime.KeepAlive(st)
	return closed
}

// Close flushes all pending records and closes the stream. The stream cannot be
// used after Close, and calling Close again returns nil. The native handle is
// freed even if the flush fails.
//
// With an AckCallback, Close waits for running callbacks for up to
// CallbackMaxWaitTimeMs (CallbackWaitForever: no limit). If a callback still
// runs then, Close returns, and the SDK frees the native stream in the
// background once that callback returns. If the callback never returns, the
// native stream is never freed. No callback starts after Close returns. A
// second Close, including one from a callback, returns nil at once.
//
// Close must not overlap other calls on the stream. Wait for the goroutines
// that ingest, flush, or wait on this stream to return before you call Close:
// Close frees the native handle, and a call that is still running can use it
// after the free.
//
// Close returns an error if the flush fails, or if a stream failure already
// closed the stream while records were unacknowledged. Resume the stream and
// replay the records above its watermark in that case. A deferred Close drops
// its error, so call Flush and check its error to confirm that every record was
// acknowledged.
//
// Example:
//
//	defer stream.Close()
func (st *ZerobusPersistentStream) Close() error {
	if st.closed.Swap(true) || st.ptr == nil {
		return nil // Already closed, or zero-value
	}

	err := persistentClose(st.ptr)
	// Always free, even if close failed. Free waits for a running callback
	// in the background, so Close does not wait for it again.
	releaseNative(st.ackKey, st.ptr, persistentFree)
	st.ackKey = 0

	return err
}
