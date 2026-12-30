package zerobus

import (
	"errors"
	"time"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// Error is the error type returned by SDK, Stream and UnaryClient operations.
// It wraps the underlying cause and reports whether reconnecting or retrying
// the operation could succeed.
//
// Not every error returned by the SDK is an *Error; wrapped standard-library
// and context errors also flow through. Use errors.As to test for it, or the
// package-level Retryable helper, which handles both cases:
//
//	if _, err := stream.IngestRecordOffset(rec); err != nil {
//	    if zerobus.Retryable(err) {
//	        // temporary — a retry or fresh stream may succeed
//	    } else {
//	        // permanent — fix configuration or input before retrying
//	    }
//	}
type Error struct {
	// Op is the SDK operation that failed (e.g. "CreateStream", "Flush",
	// "IngestRecords").
	Op string
	// cause is the underlying error.
	cause error
	// retryable records whether the failure is temporary.
	retryable bool
}

func (e *Error) Error() string {
	if e.Op == "" {
		return e.cause.Error()
	}
	return "zerobus: " + e.Op + ": " + e.cause.Error()
}

// Unwrap exposes the underlying cause for errors.Is / errors.As.
func (e *Error) Unwrap() error { return e.cause }

// Retryable reports whether the failure is temporary and a retry (or a fresh
// stream) may succeed. A non-retryable error indicates a permanent condition —
// invalid configuration, bad input, or a rejected credential — that a retry
// cannot fix.
func (e *Error) Retryable() bool { return e.retryable }

// RetryAfter returns how long the server asked the caller to wait before it
// retries, taken from the Retry-After header of an HTTP 408 or 429 response.
// The SDK caps the wait at 60 seconds. It returns 0 when the server gave no
// such hint. GetToken and FetchProtoDescriptorFromUC make one attempt, so a
// caller that retries them can wait this long first.
func (e *Error) RetryAfter() time.Duration {
	var hinter interface{ RetryAfter() time.Duration }
	if !errors.As(e.cause, &hinter) {
		return 0
	}
	return min(max(hinter.RetryAfter(), 0), authctx.MaxRetryAfter)
}

// wrapErr wraps a core/transport error as an *Error tagged with the operation
// name, deriving retryability from the core's classification. A nil error
// wraps to nil so call sites can wrap unconditionally.
func wrapErr(op string, err error) error {
	if err == nil {
		return nil
	}
	// Preserve an already-classified *Error rather than double-wrapping; just
	// attach the operation if it lacks one.
	var e *Error
	if errors.As(err, &e) {
		if e.Op == "" {
			e.Op = op
		}
		return err
	}
	return &Error{Op: op, cause: err, retryable: stream.IsRetryable(err)}
}

// Retryable reports whether err (or any error it wraps) is temporary. It is the
// package-level counterpart to (*Error).Retryable and also classifies raw
// core/transport errors that were not wrapped as an *Error.
//
// Only known temporary errors are retryable; any other error is permanent. The
// temporary errors are: a gRPC status from the server other than a terminal one
// (InvalidArgument, Unauthenticated, PermissionDenied, OutOfRange,
// Unimplemented, NotFound, FailedPrecondition); a lost connection (io.EOF,
// io.ErrUnexpectedEOF, a network timeout or a failed connection
// (*net.OpError), a connection reset, abort, refusal or broken pipe, a failed
// reconnect dial); a clean close of the stream by the server; an open,
// acknowledgment or flush timeout of the SDK; a Flush or WaitForOffset that
// Close or SDK.Close ended before its records were acknowledged; a token
// endpoint failure with HTTP status 408, 429 or 5xx, or a dropped response; and
// any error that implements IsRetryable() bool and returns true. A cancel or
// deadline of the caller's own context is permanent, and so is another
// net.Error, such as a raw syscall.Errno.
//
// Retryable classifies the cause, not the stream. After a flush timeout the
// stream is still open: call Flush or WaitForOffset again, and do not ingest
// the records again, or they are written twice. On a closed or failed stream,
// replay GetUnackedBatches on a new stream.
func Retryable(err error) bool {
	if err == nil {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		return e.retryable
	}
	return stream.IsRetryable(err)
}
