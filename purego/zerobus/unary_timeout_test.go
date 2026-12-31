package zerobus

import (
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUnaryAttemptTimeoutKeepsUnderlyingStatusCause(t *testing.T) {
	cause := status.Error(codes.Canceled, "attempt canceled")
	err := fmt.Errorf("%w: %w", &unaryAttemptTimeout{timeout: 200 * time.Millisecond}, cause)
	const want = "InsertRecords attempt timed out after 200 ms: rpc error: code = Canceled desc = attempt canceled"
	if err.Error() != want || status.Code(err) != codes.DeadlineExceeded || !Retryable(err) || !errors.Is(err, cause) {
		t.Fatalf("error = %v, code = %v, retryable = %v; want %q and retryable deadline with cause", err, status.Code(err), Retryable(err), want)
	}
}
