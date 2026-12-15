//go:build zerobus_pat

package zerobus_test

import (
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// newPATUnaryClient builds a JSON unary client on srv that uses a personal
// access token provider.
func newPATUnaryClient(t *testing.T, srv *unaryServer, opts ...zerobus.UnaryOption) *zerobus.UnaryClient {
	t.Helper()
	sdk, _ := newUnarySDK(t, srv)
	provider, err := zerobus.NewPersonalAccessTokenHeadersProvider(testPAT)
	if err != nil {
		t.Fatal(err)
	}
	client, err := sdk.NewUnaryClientWithProvider("main.sales.orders", provider,
		append([]zerobus.UnaryOption{zerobus.WithUnaryJSON()}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// A rejected PAT is terminal on the unary path: the token cannot be refreshed,
// so even with retries configured, the rejection is not retried.
func TestUnaryClientDoesNotRetryAPATRejection(t *testing.T) {
	srv := &unaryServer{script: steps(codes.Unauthenticated)}
	client := newPATUnaryClient(t, srv, zerobus.WithUnaryRecoveryRetries(2))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err == nil {
		t.Fatal("IngestRecords succeeded, want the Unauthenticated rejection")
	} else {
		if got := status.Code(err); got != codes.Unauthenticated {
			t.Errorf("status = %v, want %v", got, codes.Unauthenticated)
		}
		if zerobus.Retryable(err) {
			t.Errorf("error %v is retryable, want terminal", err)
		}
	}
	if n := srv.callCount(); n != 1 {
		t.Errorf("calls = %d, want 1", n)
	}
}

// A PAT provider loses only the auth retry: a transient error is still retried.
func TestUnaryClientRetriesATransientErrorWithAPAT(t *testing.T) {
	srv := &unaryServer{script: steps(codes.Unavailable)}
	client := newPATUnaryClient(t, srv,
		zerobus.WithUnaryRecoveryRetries(1), zerobus.WithUnaryRecoveryBackoff(10*time.Millisecond))
	if _, err := client.IngestRecords(ctxT(t), recs(`{}`)); err != nil {
		t.Fatalf("IngestRecords: %v, want success after one retry", err)
	}
	if n := srv.callCount(); n != 2 {
		t.Errorf("calls = %d, want 2", n)
	}
}
