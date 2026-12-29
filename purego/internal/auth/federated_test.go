package auth

import (
	"context"
	"errors"
	"testing"
)

func TestIDPTokenSupplierCallerCancellationIsNotRetryable(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err := callIDPTokenSupplier(ctx, func(ctx context.Context) (string, error) {
		return "", ctx.Err()
	})
	if !errors.Is(err, context.Canceled) || isRetryable(err) {
		t.Fatalf("err = %v, want non-retryable context.Canceled", err)
	}
}
