package zerobus

import (
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// StreamStats is a point-in-time view of a stream's counters, returned by
// Stream.Stats. Each field is read separately, so a snapshot taken during
// concurrent ingest or acknowledgment can mix values from slightly different
// moments.
type StreamStats struct {
	// RecordsInFlight counts records accepted by an ingest call and not yet
	// acknowledged. A batch counts one per record. After a terminal failure it
	// keeps the records that were never acknowledged.
	RecordsInFlight uint64
	// LastAckedOffset is the offset of the most recent fully acknowledged ingest
	// call, or nil before the first. It never decreases.
	LastAckedOffset *int64
	// Reconnects counts automatic recoveries that completed since the stream was
	// created. The first open is not counted.
	Reconnects uint64
	// LastError is the most recent error the stream recorded, or nil. Routine
	// server pauses are not recorded, and neither is a close you requested,
	// unless the server answers its half-close with an error status or ends
	// it while records are unacknowledged. A server close without a close
	// signal is recorded. After a terminal failure it holds the terminal cause.
	LastError *LastStreamError
	// CallbackPanics counts panics recovered from AckCallback methods.
	CallbackPanics uint64
}

// LastStreamError describes the error a stream recorded as its last error.
type LastStreamError struct {
	// Message is the error text, the same as Err.Error(). Do not parse it; use
	// Err with errors.As to tell error kinds apart.
	Message string
	// Retryable reports whether a retry or a fresh stream may succeed.
	Retryable bool
	// Time is when the stream recorded the error.
	Time time.Time
	// Err is the error the stream recorded, as a fresh *Error without an
	// operation.
	Err error

	grpcCode      uint32
	hasGRPCCode   bool
	retryDelay    time.Duration
	hasRetryDelay bool
}

// GRPCCode returns the numeric gRPC status code, the value of a
// google.golang.org/grpc/codes.Code, and reports false when the error carries
// no gRPC status. A clean server close (a close without a close signal) is
// recorded as a gRPC OK status, so GRPCCode reports OK for it.
func (e *LastStreamError) GRPCCode() (uint32, bool) {
	return e.grpcCode, e.hasGRPCCode
}

// RetryDelay returns the retry delay the server sent in a RetryInfo detail, and
// reports false when the error carries no status or no RetryInfo detail. The
// server can send the hint with any status. This is the server's hint. The SDK
// applies it to its own wait only for ResourceExhausted; other waits use the
// backoff setting.
func (e *LastStreamError) RetryDelay() (time.Duration, bool) {
	return e.retryDelay, e.hasRetryDelay
}

// Stats returns a snapshot of the stream's counters. It takes no lock that
// ingest or acknowledgment holds, and does not wait for the stream's
// goroutines, so it is cheap to call from a monitoring loop. It is safe to
// call after the stream is closed.
func (s *Stream) Stats() StreamStats {
	c := s.core.Counters()
	st := StreamStats{
		RecordsInFlight: c.RecordsInFlight,
		Reconnects:      c.Reconnects,
		CallbackPanics:  c.CallbackPanics,
	}
	if c.LastAckedOffset >= 0 {
		off := c.LastAckedOffset
		st.LastAckedOffset = &off
	}
	if c.LastError != nil {
		st.LastError = newLastStreamError(c.LastError, c.LastErrorAt)
	}
	return st
}

func newLastStreamError(err error, at time.Time) *LastStreamError {
	retryable := stream.IsRetryable(err)
	e := &LastStreamError{
		Message:   err.Error(),
		Retryable: retryable,
		Time:      at,
		Err:       &Error{cause: err, retryable: retryable},
	}
	if code, ok := stream.StatusCode(err); ok {
		e.grpcCode, e.hasGRPCCode = code, true
	}
	if d, ok := stream.ServerRetryDelay(err); ok {
		e.retryDelay, e.hasRetryDelay = d, true
	}
	return e
}
