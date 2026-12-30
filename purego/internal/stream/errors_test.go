package stream

import (
	"fmt"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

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
