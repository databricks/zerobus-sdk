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

// ServerRetryDelay, for stats, reports the hint from any status; the wait the
// SDK applies still honors it only for ResourceExhausted.
func TestServerRetryDelayReportsHintFromAnyStatus(t *testing.T) {
	err := errWithRetryInfo(t, codes.Unavailable, 1500*time.Millisecond)
	got, ok := ServerRetryDelay(err)
	if !ok || got != 1500*time.Millisecond {
		t.Fatalf("ServerRetryDelay = %v, %v; want 1500ms, true", got, ok)
	}
	if code, ok := StatusCode(err); !ok || code != uint32(codes.Unavailable) {
		t.Fatalf("StatusCode = %d, %v; want Unavailable", code, ok)
	}
	if d := retryDelay(time.Second, err); d < time.Second || d >= 2*time.Second {
		t.Fatalf("retryDelay with an Unavailable hint = %v, want the base only", d)
	}
}

func TestRetryDelayZeroBaseWithoutHintIsZero(t *testing.T) {
	if got := retryDelay(0, nil); got != 0 {
		t.Fatalf("retryDelay(0) = %v, want 0", got)
	}
}

// A bare server close carries no wire status, but the SDK models it as gRPC
// OK, the way the reference core records it, so StatusCode reports OK for it —
// bare and wrapped.
func TestStatusCodeReportsOKForBareServerClose(t *testing.T) {
	for _, err := range []error{
		errServerClosedStream,
		fmt.Errorf("stream: run failed: %w", errServerClosedStream),
	} {
		if got, ok := StatusCode(err); !ok || got != uint32(codes.OK) {
			t.Fatalf("StatusCode(%v) = %d, %v; want OK, true", err, got, ok)
		}
	}
}

func TestRetryDelaySaturatesInsteadOfOverflowing(t *testing.T) {
	if got := retryDelay(time.Duration(math.MaxInt64), nil); got != math.MaxInt64 {
		t.Fatalf("retryDelay(MaxInt64) = %v, want MaxInt64", got)
	}
}
