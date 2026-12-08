package stream

import (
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
	if server, ok := serverRetryDelay(err); ok && server > floor {
		floor = server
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

// serverRetryDelay returns the delay the server asked for in a google.rpc.RetryInfo
// detail, for a ResourceExhausted status. It reports false otherwise.
func serverRetryDelay(err error) (time.Duration, bool) {
	st, ok := status.FromError(err)
	if !ok || st.Code() != codes.ResourceExhausted {
		return 0, false
	}
	for _, detail := range st.Details() {
		info, ok := detail.(*errdetails.RetryInfo)
		if !ok || info.GetRetryDelay() == nil {
			continue
		}
		return info.GetRetryDelay().AsDuration(), true
	}
	return 0, false
}
