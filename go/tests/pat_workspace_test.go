//go:build zerobus_pat

package tests

import (
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

func TestPersonalAccessTokenStreamWithoutWorkspaceURL(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("start mock server: %v", err)
	}
	defer grpcServer.Stop()
	mockServer.InjectResponses(testTableName, []MockResponse{CreateStreamResponse("pat_without_workspace", 0)})

	sdk, err := zerobus.NewZerobusSdk(serverURL, "")
	if err != nil {
		t.Fatalf("create SDK without workspace URL: %v", err)
	}
	defer sdk.Free()

	options := zerobus.DefaultStreamConfigurationOptions()
	options.RecordType = zerobus.RecordTypeJson
	options.Recovery = false
	stream, err := sdk.CreateStreamWithPersonalAccessToken(
		zerobus.TableProperties{TableName: testTableName},
		testPersonalAccessToken,
		options,
	)
	if err != nil {
		t.Fatalf("create PAT stream without workspace URL: %v", err)
	}
	defer stream.Close()

	auths := mockServer.GetStreamAuths()
	if len(auths) != 1 {
		t.Fatalf("got %d stream attempts, want 1", len(auths))
	}
	if got, want := auths[0].Authorization, "Bearer "+testPersonalAccessToken; got != want {
		t.Errorf("authorization = %q, want %q", got, want)
	}
	if got := auths[0].TableName; got != testTableName {
		t.Errorf("table-name header = %q, want %q", got, testTableName)
	}
}
