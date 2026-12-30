package stream

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestDeadlineErrorsKeepCausesAndClassification(t *testing.T) {
	cause := fmt.Errorf("open: %w", context.DeadlineExceeded)
	for _, tc := range []struct {
		name      string
		err       error
		message   string
		retryable bool
	}{
		{"open", &openBudgetExceeded{cause: cause}, "stream: open budget exceeded: open: context deadline exceeded", true},
		{"wait", &deadlineExceeded{cause: context.DeadlineExceeded}, "context deadline exceeded", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.err.Error() != tc.message || status.Code(tc.err) != codes.DeadlineExceeded ||
				IsRetryable(tc.err) != tc.retryable || !errors.Is(tc.err, context.DeadlineExceeded) {
				t.Fatalf("error = %v, code = %v, retryable = %v", tc.err, status.Code(tc.err), IsRetryable(tc.err))
			}
		})
	}
}

// A server status that arrives as the open deadline expires keeps its code and
// RetryInfo delay, so recovery still waits as long as the server asked.
func TestOpenBudgetExceededKeepsServerRetryDelay(t *testing.T) {
	cause := fmt.Errorf("stream: open: %w", errWithRetryInfo(t, codes.ResourceExhausted, 3*time.Second))
	err := &openBudgetExceeded{cause: cause}
	if got := status.Code(err); got != codes.ResourceExhausted {
		t.Fatalf("code = %v, want ResourceExhausted", got)
	}
	if delay, ok := serverRetryDelay(err); !ok || delay != 3*time.Second {
		t.Fatalf("serverRetryDelay = %v, %v; want 3s, true", delay, ok)
	}
}
