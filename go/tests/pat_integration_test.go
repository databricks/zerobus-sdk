//go:build zerobus_pat

package tests

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	zerobus "github.com/databricks/zerobus-sdk/go"
	"google.golang.org/grpc/codes"
)

// testPersonalAccessToken is a placeholder, not a real credential; it is
// distinctive so a leak into an error message is easy to detect.
const testPersonalAccessToken = "dapi-go-integration-test-pat"

// TestSuccessfulStreamCreationWithPersonalAccessToken verifies that a PAT stream
// sends the token as a bearer token with the table-name header, and that records
// ingested on it are acknowledged.
func TestSuccessfulStreamCreationWithPersonalAccessToken(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	const numRecords = 3
	responses := []MockResponse{CreateStreamResponse("pat_stream", 0)}
	for i := 0; i < numRecords; i++ {
		responses = append(responses, RecordAckResponse(int64(i), 0))
	}
	mockServer.InjectResponses(testTableName, responses)

	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("Failed to create SDK: %v", err)
	}
	defer sdk.Free()

	tableProps := zerobus.TableProperties{
		TableName:       testTableName,
		DescriptorProto: CreateTestDescriptorProto(),
	}

	options := &zerobus.StreamConfigurationOptions{
		MaxInflightRequests: 100,
		// Bounded so a missing ack fails the test instead of hitting the go test timeout.
		FlushTimeoutMs: 10000,
	}

	stream, err := sdk.CreateStreamWithPersonalAccessToken(tableProps, testPersonalAccessToken, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	auths := mockServer.GetStreamAuths()
	if len(auths) != 1 {
		t.Fatalf("got %d stream attempts, want 1", len(auths))
	}
	if got, want := auths[0].Authorization, "Bearer "+testPersonalAccessToken; got != want {
		t.Errorf("authorization metadata = %q, want %q", got, want)
	}
	if got := auths[0].TableName; got != testTableName {
		t.Errorf("x-databricks-zerobus-table-name metadata = %q, want %q", got, testTableName)
	}

	for i := 0; i < numRecords; i++ {
		if _, err := stream.IngestRecordOffset([]byte(fmt.Sprintf("pat record %d", i))); err != nil {
			t.Fatalf("Failed to ingest record %d: %v", i, err)
		}
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	if got := mockServer.GetWriteCount(); got != numRecords {
		t.Errorf("write count = %d, want %d", got, numRecords)
	}
	if got := mockServer.GetMaxOffsetSent(); got != numRecords-1 {
		t.Errorf("max offset = %d, want %d", got, numRecords-1)
	}
}

// TestPersonalAccessTokenAuthRejectionIsTerminal verifies that a PAT rejected
// during initial setup fails at once with a non-retryable error: a PAT cannot be
// refreshed, so the one-shot auth retry other credentials get is skipped.
func TestPersonalAccessTokenAuthRejectionIsTerminal(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		ErrorResponse(codes.Unauthenticated, "token rejected", 0),
		// Consumed only if the SDK wrongly retries the rejected PAT.
		CreateStreamResponse("unexpected_retry", 0),
	})

	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("Failed to create SDK: %v", err)
	}
	defer sdk.Free()

	tableProps := zerobus.TableProperties{
		TableName:       testTableName,
		DescriptorProto: CreateTestDescriptorProto(),
	}

	options := &zerobus.StreamConfigurationOptions{
		MaxInflightRequests: 100,
		Recovery:            true,
		RecoveryRetries:     5,
	}

	stream, err := sdk.CreateStreamWithPersonalAccessToken(tableProps, testPersonalAccessToken, options)
	if err == nil {
		stream.Close()
		t.Fatal("Expected the PAT auth rejection to terminate stream creation")
	}

	var zbErr *zerobus.ZerobusError
	if !errors.As(err, &zbErr) {
		t.Fatalf("expected *zerobus.ZerobusError, got %T: %v", err, err)
	}
	if zbErr.IsRetryable {
		t.Errorf("expected a non-retryable error, got: %v", err)
	}
	if !strings.Contains(zbErr.Message, "token rejected") {
		t.Errorf("error message %q does not carry the server's status message", zbErr.Message)
	}
	if strings.Contains(err.Error(), testPersonalAccessToken) {
		t.Errorf("error message must not contain the token: %v", err)
	}
	auths := mockServer.GetStreamAuths()
	if len(auths) != 1 {
		t.Fatalf("got %d stream attempts, want 1", len(auths))
	}
	if got, want := auths[0].Authorization, "Bearer "+testPersonalAccessToken; got != want {
		t.Errorf("authorization metadata = %q, want %q", got, want)
	}
}

// TestPersonalAccessTokenStreamDeliversAcks verifies that a PAT stream delivers
// each OnAck to its AckCallback, in offset order.
func TestPersonalAccessTokenStreamDeliversAcks(t *testing.T) {
	const records = 3
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(records)})
	cb := newAckChannelCallback()

	options := zerobus.DefaultStreamConfigurationOptions()
	options.AckCallback = cb
	stream, err := sdk.CreateStreamWithPersonalAccessToken(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		testPersonalAccessToken,
		options,
	)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	ingestRecords(t, stream, 0, records)
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	acks := receiveN(t, cb.acks, records, "OnAck calls")
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)

	if len(acks) != records {
		t.Fatalf("OnAck calls = %v, want %d offsets", acks, records)
	}
	for i, offset := range acks {
		if offset != int64(i) {
			t.Fatalf("OnAck offsets = %v, want 0..%d in order", acks, records-1)
		}
	}
}
