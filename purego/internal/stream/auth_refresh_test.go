package stream

import (
	"testing"

	"github.com/databricks/zerobus-sdk/purego/internal/transport"
)

// Every provider other than the SDK's personal access token provider gets the
// initial refresh retry, in either build, and no provider method is called to
// decide it.
func TestCanRefreshCredentialsForCallerProviders(t *testing.T) {
	refusing := &canRefreshMethodProvider{canRefresh: false}
	agreeing := &canRefreshMethodProvider{canRefresh: true}
	tests := []struct {
		name     string
		provider transport.HeadersProvider
	}{
		{name: "provider without CanRefresh", provider: &countingHeadersProvider{}},
		{name: "CanRefresh returns false", provider: refusing},
		{name: "CanRefresh returns true", provider: agreeing},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if !canRefreshCredentials(tc.provider) {
				t.Fatal("canRefreshCredentials = false, want true")
			}
		})
	}
	if got := refusing.canRefreshCalls.Load() + agreeing.canRefreshCalls.Load(); got != 0 {
		t.Fatalf("CanRefresh calls = %d, want 0", got)
	}
}
