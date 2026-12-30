package stream

import (
	"errors"
	"math"
	"math/rand/v2"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// RetryDelay returns the stream retry delay for use by other internal clients.
func RetryDelay(base time.Duration, err error) time.Duration {
	return retryDelay(base, err)
}

// retryDelay returns how long to wait before the next attempt, matching
// retry_delay in rust/sdk/src/backoff.rs.
//
// Without a server hint the wait is base plus a uniformly random jitter of up to
// base. With one, it is the larger of the hint and base, plus jitter of up to that
// floor, so it is at least the server's delay. A non-positive base with no hint
// gives zero.
func retryDelay(base time.Duration, err error) time.Duration {
	floor := base
	// ResourceExhausted is the only code whose hint the SDK applies to its own
	// wait.
	if st, ok := status.FromError(err); ok && st.Code() == codes.ResourceExhausted {
		if server, ok := retryInfoDelay(st); ok && server > floor {
			floor = server
		}
	}
	if floor <= 0 {
		return 0
	}
	jitter := time.Duration(rand.Int64N(int64(floor)))
	if floor > math.MaxInt64-jitter {
		return math.MaxInt64
	}
	return floor + jitter
}

// ServerRetryDelay returns the RetryInfo delay the server sent with err, for
// stats. The server can send the hint with any status, so this reads it from
// any status; the SDK itself applies the hint only to ResourceExhausted (see
// retryDelay). It reports false when the error carries no status or no
// RetryInfo detail.
func ServerRetryDelay(err error) (time.Duration, bool) {
	st, ok := status.FromError(err)
	if !ok {
		return 0, false
	}
	return retryInfoDelay(st)
}

// StatusCode returns the numeric gRPC status code carried by err, if any. A
// bare server close (errServerClosedStream) carries no wire status, but the
// SDK models it as a gRPC OK status, the way the reference core records it, so
// StatusCode reports OK for it.
func StatusCode(err error) (uint32, bool) {
	if errors.Is(err, errServerClosedStream) {
		return uint32(codes.OK), true
	}
	st, ok := status.FromError(err)
	if !ok {
		return 0, false
	}
	return uint32(st.Code()), true
}

// retryInfoDelay returns the delay in the first google.rpc.RetryInfo detail of
// st, and reports false when it carries none.
func retryInfoDelay(st *status.Status) (time.Duration, bool) {
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.RetryInfo)
		if !ok || info.GetRetryDelay() == nil {
			continue
		}
		return info.GetRetryDelay().AsDuration(), true
	}
	return 0, false
}
