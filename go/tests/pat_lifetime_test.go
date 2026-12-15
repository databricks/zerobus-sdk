//go:build zerobus_pat

package tests

import (
	"runtime"
	"sync/atomic"
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// A PAT create borrows the SDK across a blocking FFI call. Defer the finalizer's
// Free so a failure is reported without freeing the native SDK during the call.
func TestPersonalAccessTokenCreateKeepsSdkAlive(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatal(err)
	}
	defer grpcServer.Stop()
	mockServer.InjectResponses(testTableName, []MockResponse{CreateStreamResponse("pat_lifetime", lifetimeAckDelayMs)})

	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatal(err)
	}
	var finalized atomic.Bool
	returned := make(chan struct{})
	runtime.SetFinalizer(sdk, nil)
	runtime.SetFinalizer(sdk, func(s *zerobus.ZerobusSdk) {
		finalized.Store(true)
		go func() {
			<-returned
			s.Free()
		}()
	})
	defer close(returned)

	check := gcDuringCall(&finalized)
	stream, err := sdk.CreateStreamWithPersonalAccessToken(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		testPersonalAccessToken,
		&zerobus.StreamConfigurationOptions{MaxInflightRequests: 100, Recovery: false},
	)
	check(t, "CreateStreamWithPersonalAccessToken")
	if err != nil {
		t.Fatalf("create stream: %v", err)
	}
	stream.Close()
}
