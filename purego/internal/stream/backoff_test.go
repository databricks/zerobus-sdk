package stream

import (
	"fmt"
	"math"
	"testing"
	"time"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/databricks/zerobus-sdk/purego/internal/authctx"
)

// errWithRetryInfo returns a gRPC error with the given code and a RetryInfo detail.
func errWithRetryInfo(t *testing.T, code codes.Code, delay time.Duration) error {
	t.Helper()
	st, err := status.New(code, "rejected").WithDetails(
		&errdetails.RetryInfo{RetryDelay: durationpb.New(delay)})
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}
	return st.Err()
}

func TestRetryDelayWithoutHintIsBasePlusJitter(t *testing.T) {
	seen := map[time.Duration]struct{}{}
	for range 200 {
		got := retryDelay(time.Second, nil)
		if got < time.Second || got >= 2*time.Second {
			t.Fatalf("retryDelay(1s) = %v, want [1s, 2s)", got)
		}
		seen[got] = struct{}{}
	}
	if len(seen) < 2 {
		t.Fatal("200 waits were all equal; jitter is missing")
	}
}

func TestRetryDelayHonorsServerRetryInfo(t *testing.T) {
	err := errWithRetryInfo(t, codes.ResourceExhausted, 60*time.Second)
	for range 200 {
		got := retryDelay(2*time.Second, err)
		if got < 60*time.Second || got >= 120*time.Second {
			t.Fatalf("retryDelay with a 60s hint = %v, want [60s, 120s)", got)
		}
	}
}

func TestRetryDelayHintBelowBaseKeepsBaseFloor(t *testing.T) {
	err := errWithRetryInfo(t, codes.ResourceExhausted, 100*time.Millisecond)
	for range 200 {
		got := retryDelay(2*time.Second, err)
		if got < 2*time.Second || got >= 4*time.Second {
			t.Fatalf("retryDelay with a 100ms hint = %v, want [2s, 4s)", got)
		}
	}
}

func TestRetryDelayIgnoresRetryInfoOnOtherCodes(t *testing.T) {
	err := errWithRetryInfo(t, codes.Unavailable, time.Minute)
	if got := retryDelay(time.Second, err); got >= 2*time.Second {
		t.Fatalf("retryDelay with a hint on UNAVAILABLE = %v, want the base only", got)
	}
}

func TestRetryDelayZeroBaseWithoutHintIsZero(t *testing.T) {
	if got := retryDelay(0, nil); got != 0 {
		t.Fatalf("retryDelay(0) = %v, want 0", got)
	}
}

func TestRetryDelaySaturatesInsteadOfOverflowing(t *testing.T) {
	if got := retryDelay(time.Duration(math.MaxInt64), nil); got != math.MaxInt64 {
		t.Fatalf("retryDelay(MaxInt64) = %v, want MaxInt64", got)
	}
}

// retryAfterError is an error that carries a token endpoint's Retry-After hint.
type retryAfterError struct{ delay time.Duration }

func (retryAfterError) Error() string               { return "token endpoint busy" }
func (retryAfterError) IsRetryable() bool           { return true }
func (e retryAfterError) RetryAfter() time.Duration { return e.delay }

func TestRetryDelayHonorsRetryAfterHint(t *testing.T) {
	err := fmt.Errorf("open: %w", retryAfterError{delay: 60 * time.Second})
	for range 200 {
		got := retryDelay(2*time.Second, err)
		if got < 60*time.Second || got >= 120*time.Second {
			t.Fatalf("retryDelay with a 60s Retry-After = %v, want [60s, 120s)", got)
		}
	}
}

// A hint from a custom headers provider is not parsed by the SDK, so it is
// capped where it is read.
func TestRetryDelayCapsALongRetryAfterHint(t *testing.T) {
	err := fmt.Errorf("open: %w", retryAfterError{delay: time.Hour})
	for range 200 {
		got := retryDelay(time.Millisecond, err)
		if got < authctx.MaxRetryAfter || got >= 2*authctx.MaxRetryAfter {
			t.Fatalf("retryDelay with a 1h hint = %v, want [%v, %v)",
				got, authctx.MaxRetryAfter, 2*authctx.MaxRetryAfter)
		}
	}
}
