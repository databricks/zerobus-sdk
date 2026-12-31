package zerobus

import (
	"errors"

	"github.com/databricks/zerobus-sdk/purego/internal/sdkerrors"
	"github.com/databricks/zerobus-sdk/purego/internal/stream"
)

// ErrClosed matches operations rejected because the stream or SDK was closed.
// An ingest rejected after terminal stream failure also matches it.
var ErrClosed = sdkerrors.ErrClosed

// ErrPayloadTooLarge matches a stream or unary request that exceeds a limit.
var ErrPayloadTooLarge = stream.ErrPayloadTooLarge

// ErrStreamStillActive matches a request for unacknowledged records on an
// active stream.
var ErrStreamStillActive = stream.ErrStreamStillActive

// ErrOffsetExhausted matches an ingest after the logical offset space is full.
var ErrOffsetExhausted = stream.ErrOffsetExhausted

// ErrStreamRecreated matches a RecreateStream of a stream that was already
// recreated, or that another RecreateStream call is recreating. Recreate the
// stream that RecreateStream returned instead. It is not retryable.
var ErrStreamRecreated = errors.New("zerobus: stream already recreated")

// ErrInvalidArgument matches input rejected by SDK validation. It does not
// match a server gRPC InvalidArgument status.
var ErrInvalidArgument = sdkerrors.ErrInvalidArgument

var errSDKClosed = sdkerrors.Mark(errors.New("SDK is closed"), sdkerrors.ErrClosed)

// invalidArgErr wraps a caller input error as a non-retryable *Error that
// matches ErrInvalidArgument.
func invalidArgErr(op string, err error) error {
	return &Error{Op: op, cause: sdkerrors.Mark(err, sdkerrors.ErrInvalidArgument), retryable: false}
}

// Error is the error type returned by SDK, Stream and UnaryClient operations.
// It wraps the underlying cause and reports whether reconnecting or retrying
// the operation could succeed.
//
// When one of the SDK's own timeouts expires, status.Code reports
// codes.DeadlineExceeded: a stream open or reconnect attempt past
// WithRecoveryTimeout, a unary attempt past WithUnaryLackOfAckTimeout, no
// acknowledgment within WithLackOfAckTimeout (all retryable), and Flush,
// WaitForOffset or Close past WithFlushTimeout (not retryable). On a stream, an
// error from a caller context that ended first keeps that context's error
// instead. A unary call also wraps its last attempt's error, so status.Code can
// report that attempt's code, codes.DeadlineExceeded included; use
// errors.Is(err, ctx.Err()) to detect your own deadline. Use
// status.Code, not errors.Is(err, context.DeadlineExceeded), to detect these
// timeouts: the lack-of-acknowledgment error does not wrap
// context.DeadlineExceeded. When the server's own status arrives as an open
// attempt times out, status.Code reports that status. Use Retryable to check
// the error's classification.
//
// Not every error returned by the SDK is an *Error; wrapped standard-library
// and context errors also flow through. Use errors.As to test for it, or the
// package-level Retryable helper, which handles both cases. If the cause is a
// server gRPC status, grpc-go's status.FromError and status.Code can read it
// through the error chain.
//
//	if _, err := stream.IngestRecordOffset(rec); err != nil {
//	    if zerobus.Retryable(err) {
//	        // transient — a retry or fresh stream may succeed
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
	// retryable records whether the failure is transient.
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

// Retryable reports whether the failure is transient and a retry (or a fresh
// stream) may succeed. A non-retryable error indicates a permanent condition —
// invalid configuration, bad input, or a rejected credential — that a retry
// cannot fix.
//
// Deprecated: use Retryable(err). It will be removed in v1.0.0.
func (e *Error) Retryable() bool { return e.retryable }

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

// Retryable reports whether err (or any error it wraps) is transient. It also
// classifies core and transport errors that were not wrapped as an *Error.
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
