//go:build zerobus_pat

package stream

import (
	"context"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/internal/auth"
)

func TestCanRefreshCredentialsPersonalAccessToken(t *testing.T) {
	p, err := auth.NewPersonalAccessTokenHeadersProvider("dapi-test-token")
	if err != nil {
		t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
	}
	if canRefreshCredentials(p) {
		t.Fatal("canRefreshCredentials = true, want false for a personal access token")
	}
}

// A personal access token skips the initial refresh retry: the first
// rejection is terminal and non-retryable even though recovery is on and
// budget remains.
func TestCoreStreamInitialAuthRejectionWithPersonalAccessTokenIsTerminal(t *testing.T) {
	for _, code := range []codes.Code{codes.Unauthenticated, codes.PermissionDenied} {
		t.Run(code.String(), func(t *testing.T) {
			provider, err := auth.NewPersonalAccessTokenHeadersProvider("dapi-test-token")
			if err != nil {
				t.Fatalf("NewPersonalAccessTokenHeadersProvider: %v", err)
			}
			params := testParams()
			params.HeadersProvider = provider
			opener := &authRefreshOpener{
				rpc:        newFakeRPC(),
				rejections: 1,
				code:       code,
			}
			cfg := testConfig()
			cfg.Recovery = RecoveryEnabled
			cfg.RecoveryRetries = 3
			cfg.RecoveryBackoff = time.Millisecond
			cs := newCoreForTest(params, cfg, opener, nil)
			t.Cleanup(func() { cs.Close() })

			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			err = cs.WaitReady(ctx)
			if status.Code(err) != code {
				t.Fatalf("WaitReady error = %v, want status %v", err, code)
			}
			if IsRetryable(err) {
				t.Fatalf("WaitReady error %v is retryable, want permanent", err)
			}
			waitCondition(t, cs.IsClosed, time.Second)
			if got := opener.openCount(); got != 1 {
				t.Fatalf("Open attempts = %d, want 1 for a personal access token", got)
			}
		})
	}
}
