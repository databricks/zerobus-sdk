package stream

import (
	"context"
	"errors"
	"fmt"
	"testing"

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
