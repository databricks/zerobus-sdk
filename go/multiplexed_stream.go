package zerobus

import (
	"fmt"
	"reflect"
	"runtime"
	"sync"
	"unsafe"
)

// Auth selects authentication for a multiplexed stream (Beta).
type Auth interface{ isAuth() }

type oauthAuth struct{ clientID, clientSecret string }

func (oauthAuth) isAuth() {}

type headersAuth struct{ provider HeadersProvider }

func (headersAuth) isAuth() {}

// OAuth selects OAuth client credentials for a multiplexed stream (Beta).
func OAuth(clientID, clientSecret string) Auth { return oauthAuth{clientID, clientSecret} }

// Headers selects a headers provider for a multiplexed stream (Beta).
func Headers(provider HeadersProvider) Auth { return headersAuth{provider} }

// MultiplexedStreamOptions configures a multiplexed stream (Beta).
type MultiplexedStreamOptions struct {
	// Options configures the sub-streams. Nil selects defaults.
	Options *StreamConfigurationOptions
}

// MessageID identifies one record or batch on its originating stream (Beta).
// IDs are opaque, can be negative, and have no global order.
type MessageID int64

// CreateMultiplexedStream opens 1 to 64 sub-streams for one table (Beta).
// MaxInflightRequests is shared and must be at least streamCount. The shared
// headers provider should be fast: its calls are serialized and count against
// each sub-stream's open timeout. The headers provider must not call methods
// of the multiplexed stream.
func (s *ZerobusSdk) CreateMultiplexedStream(tableProps TableProperties, auth Auth, streamCount int, options *MultiplexedStreamOptions) (*ZerobusMultiplexedStream, error) {
	if streamCount < 1 || streamCount > 64 {
		return nil, muxError(fmt.Sprintf("streamCount must be between 1 and 64, got %d", streamCount))
	}
	var opts *StreamConfigurationOptions
	if options != nil {
		opts = options.Options
	}
	budget := DefaultStreamConfigurationOptions().MaxInflightRequests
	if opts != nil && opts.MaxInflightRequests != 0 {
		budget = opts.MaxInflightRequests
	}
	if budget < uint64(streamCount) {
		return nil, muxError(fmt.Sprintf("Options.MaxInflightRequests (%d) must be at least streamCount (%d): each sub-stream gets MaxInflightRequests / streamCount", budget, streamCount))
	}
	switch a := auth.(type) {
	case oauthAuth:
	case headersAuth:
		if isNilProvider(a.provider) {
			return nil, muxError("Headers provider must not be nil")
		}
	default:
		return nil, muxError("auth must be OAuth or Headers")
	}
	if s.ptr == nil {
		return nil, muxError("SDK has been freed")
	}
	ptr, err := sdkCreateMultiplexedStream(s.ptr, tableProps, auth, streamCount, opts)
	runtime.KeepAlive(s)
	if err != nil {
		return nil, err
	}
	m := &ZerobusMultiplexedStream{ptr: ptr}
	runtime.SetFinalizer(m, func(m *ZerobusMultiplexedStream) {
		if m.Close() != nil {
			_ = m.Close()
		}
	})
	return m, nil
}

func isNilProvider(provider HeadersProvider) bool {
	if provider == nil {
		return true
	}
	v := reflect.ValueOf(provider)
	switch v.Kind() {
	case reflect.Chan, reflect.Func, reflect.Interface, reflect.Map, reflect.Ptr, reflect.Slice:
		return v.IsNil()
	}
	return false
}

func muxError(message string) error { return &ZerobusError{Message: message, IsRetryable: false} }
func errMultiplexedClosed() error   { return muxError("ZerobusMultiplexedStream has been closed") }

// ZerobusMultiplexedStream sends records over sub-streams to one table (Beta).
// Records are ordered within a sub-stream, not across sub-streams. Methods are
// safe for concurrent use. Ingest in a loop, then call Flush.
type ZerobusMultiplexedStream struct {
	mu              sync.RWMutex
	ptr             unsafe.Pointer
	closing         bool
	skipNativeClose bool
}

func (m *ZerobusMultiplexedStream) withPtr(recoverRecords bool, call func(unsafe.Pointer) error) error {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.ptr == nil || m.closing || (m.skipNativeClose && !recoverRecords) {
		return errMultiplexedClosed()
	}
	err := call(m.ptr)
	runtime.KeepAlive(m)
	return err
}

// IngestRecord queues one []byte protobuf record or string JSON record on the
// next sub-stream, round-robin. It returns once the record is queued and does
// not wait for the acknowledgment; when the chosen sub-stream is at capacity,
// it waits up to 30 seconds for room. Unlike the deprecated
// ZerobusStream.IngestRecord, it returns a MessageID, not a RecordAck. A
// failed call queues nothing and GetUnackedRecords does not return the
// rejected record.
func (m *ZerobusMultiplexedStream) IngestRecord(payload interface{}) (MessageID, error) {
	var id int64
	err := m.withPtr(false, func(ptr unsafe.Pointer) error {
		var err error
		switch v := payload.(type) {
		case []byte:
			id, err = muxIngestProtoRecord(ptr, v)
		case string:
			id, err = muxIngestJSONRecord(ptr, v)
		default:
			err = muxError("Invalid payload type: must be []byte or string")
		}
		return err
	})
	return MessageID(id), err
}

// IngestRecords queues a batch of []byte protobuf records or string JSON records
// on one sub-stream. All records must have the same type. The whole batch lands
// on one sub-stream, so send at least streamCount batches to spread load. An
// empty batch returns ok=false and queues nothing. A failed call queues nothing
// and GetUnackedRecords does not return the batch.
func (m *ZerobusMultiplexedStream) IngestRecords(records []interface{}) (id MessageID, ok bool, err error) {
	err = m.withPtr(false, func(ptr unsafe.Pointer) error {
		if err := validateMuxRecordCount(len(records)); err != nil {
			return err
		}
		protos, jsons, e := splitBatch(records)
		if e != nil {
			return e
		}
		var raw int64
		if jsons != nil {
			raw, ok, e = muxIngestJSONRecords(ptr, jsons)
		} else {
			raw, ok, e = muxIngestProtoRecords(ptr, protos)
		}
		id = MessageID(raw)
		return e
	})
	return
}

// WaitForMessageID waits for the record or batch identified by id. Only pass
// an ID returned by a successful ingest on this stream. A failure on another
// sub-stream does not fail the wait. Prefer Flush for batches.
func (m *ZerobusMultiplexedStream) WaitForMessageID(id MessageID) error {
	return m.withPtr(false, func(ptr unsafe.Pointer) error { return muxWaitForMessageID(ptr, int64(id)) })
}

// Flush waits for all records queued on the sub-streams to be acknowledged.
// It fails on a timeout, or once any sub-stream has failed (check IsClosed to
// tell the two apart). A timeout does not mean the records are lost: recover
// with GetUnackedRecords, which returns only the ones not acknowledged.
func (m *ZerobusMultiplexedStream) Flush() error {
	return m.withPtr(false, muxFlush)
}

// Close flushes and closes all sub-streams. After a failed Close, call
// GetUnackedRecords to recover records, then Close again to free the stream.
// After GetUnackedRecords, Close frees the stream and returns nil. Calls during
// Close fail as closed.
func (m *ZerobusMultiplexedStream) Close() error {
	m.mu.Lock()
	if m.closing {
		m.mu.Unlock()
		return errMultiplexedClosed()
	}
	if m.ptr == nil {
		m.mu.Unlock()
		return nil
	}
	if m.skipNativeClose {
		muxFree(m.ptr)
		m.ptr = nil
		m.mu.Unlock()
		return nil
	}
	ptr := m.ptr
	m.closing = true
	m.mu.Unlock()
	err := muxClose(ptr)
	m.mu.Lock()
	if err != nil {
		m.skipNativeClose = true
		m.closing = false
	} else {
		muxFree(ptr)
		m.ptr = nil
		m.closing = false
	}
	m.mu.Unlock()
	runtime.KeepAlive(m)
	return err
}

// IsClosed reports whether Close has started or a sub-stream failure was observed.
func (m *ZerobusMultiplexedStream) IsClosed() bool {
	m.mu.RLock()
	defer m.mu.RUnlock()
	if m.ptr == nil || m.closing || m.skipNativeClose {
		return true
	}
	closed := muxIsClosed(m.ptr)
	runtime.KeepAlive(m)
	return closed
}

// GetUnackedRecords returns records not acknowledged for re-sending on a new
// stream. It closes the stream if open and works after a failed Close. Each call
// returns the same snapshot; re-send it once from one caller. Call Close
// afterwards to free the stream. After Close frees it, this returns a closed error.
func (m *ZerobusMultiplexedStream) GetUnackedRecords() ([]interface{}, error) {
	var records []interface{}
	err := m.withPtr(true, func(ptr unsafe.Pointer) error {
		var err error
		records, err = muxGetUnackedRecords(ptr)
		return err
	})
	if err == nil {
		m.mu.Lock()
		if m.ptr != nil && !m.closing {
			m.skipNativeClose = true
		}
		m.mu.Unlock()
	}
	return records, err
}

func validateMuxRecordCount(count int) error {
	if count > int(^uint(0)>>1)/int(unsafe.Sizeof(uintptr(0))) {
		return muxError("Invalid record count")
	}
	return nil
}

func splitBatch(records []interface{}) (protos [][]byte, jsons []string, err error) {
	if len(records) == 0 {
		return [][]byte{}, nil, nil
	}
	switch records[0].(type) {
	case []byte:
		protos = make([][]byte, len(records))
		for i, r := range records {
			b, ok := r.([]byte)
			if !ok {
				return nil, nil, &ZerobusError{Message: "All records in batch must be of the same type ([]byte)", IsRetryable: false}
			}
			protos[i] = b
		}
		return protos, nil, nil
	case string:
		jsons = make([]string, len(records))
		for i, r := range records {
			s, ok := r.(string)
			if !ok {
				return nil, nil, &ZerobusError{Message: "All records in batch must be of the same type (string)", IsRetryable: false}
			}
			jsons[i] = s
		}
		return nil, jsons, nil
	default:
		return nil, nil, &ZerobusError{Message: "Invalid payload type: must be []byte or string", IsRetryable: false}
	}
}
