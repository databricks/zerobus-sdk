package tests

import (
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"testing"
	"time"

	zerobus "github.com/databricks/zerobus-sdk/go"
	"google.golang.org/grpc/codes"
)

func TestMain(m *testing.M) {
	// Ignore SIGPIPE to prevent the Rust FFI layer from crashing the
	// process when the mock server writes to a connection that the
	// client already closed (e.g. after a timeout).
	signal.Ignore(syscall.SIGPIPE)
	os.Exit(m.Run())
}

const testTableName = "test_catalog.test_schema.test_table"

// TestSuccessfulStreamCreation tests that a stream can be created successfully
func TestSuccessfulStreamCreation(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	// Inject responses before creating the stream
	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
	})

	// Give the server time to be fully ready
	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	t.Log("✓ Stream created successfully")
}

// TestTimeoutedStreamCreation tests that stream creation times out when the server is slow
func TestTimeoutedStreamCreation(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	// Inject a response with 300ms delay
	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 300),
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

	// Set a timeout shorter than the response delay
	options := &zerobus.StreamConfigurationOptions{
		MaxInflightRequests: 100,
		RecoveryTimeoutMs:   100,
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	_, err = sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err == nil {
		t.Fatal("Expected stream creation to fail due to timeout, but it succeeded")
	}

	// Wait for the mock server's delayed response to complete before
	// grpcServer.Stop() tears down the connection.
	time.Sleep(500 * time.Millisecond)
}

// TestNonRetriableErrorDuringStreamCreation tests that non-retriable errors fail immediately
func TestNonRetriableErrorDuringStreamCreation(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	// A non-auth non-retriable error (auth rejections may get one initial-setup
	// retry; a permanent error like InvalidArgument must still fail at once).
	mockServer.InjectResponses(testTableName, []MockResponse{
		ErrorResponse(codes.InvalidArgument, "Non-retriable error", 0),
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
	}

	headersProvider := &TestHeadersProvider{}

	_, err = sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err == nil {
		t.Fatal("Expected stream creation to fail, but it succeeded")
	}
}

// TestInitialAuthRejectionRetriesOnceThenSucceeds verifies that a single
// Unauthenticated response during initial setup consumes one recovery retry and
// the stream is then created.
func TestInitialAuthRejectionRetriesOnceThenSucceeds(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		ErrorResponse(codes.Unauthenticated, "initial authentication rejected", 0),
		CreateStreamResponse("test_stream_1", 0),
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
		RecoveryBackoffMs:   0,
		RecoveryRetries:     1,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Expected stream creation to succeed after one retry, got: %v", err)
	}
	defer stream.Close()
}

// TestRepeatedInitialAuthRejectionIsTerminal verifies that a second authentication
// rejection during initial setup is terminal: only one setup retry is allowed.
func TestRepeatedInitialAuthRejectionIsTerminal(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		ErrorResponse(codes.Unauthenticated, "initial authentication rejected", 0),
		ErrorResponse(codes.PermissionDenied, "second authentication rejected", 0),
		// A regression that retries auth failures repeatedly would consume this
		// third response instead of surfacing the second rejection.
		CreateStreamResponse("unexpected_third_attempt", 0),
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
		RecoveryBackoffMs:   0,
		RecoveryRetries:     5,
	}

	headersProvider := &TestHeadersProvider{}

	_, err = sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err == nil {
		t.Fatal("Expected the second auth rejection to terminate stream creation")
	}
}

// TestRetriableErrorWithoutRecoveryDuringStreamCreation tests that retriable errors fail without recovery
func TestRetriableErrorWithoutRecoveryDuringStreamCreation(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		ErrorResponse(codes.Unavailable, "Retriable error", 0),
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
		Recovery:            false,
		RecoveryTimeoutMs:   200,
		RecoveryBackoffMs:   200,
	}

	headersProvider := &TestHeadersProvider{}

	startTime := time.Now()
	_, err = sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	duration := time.Since(startTime)

	if err == nil {
		t.Fatal("Expected stream creation to fail, but it succeeded")
	}

	// Should fail quickly without retry
	if duration.Milliseconds() > 300 {
		t.Fatalf("Expected quick failure, but took %v", duration)
	}
}

// TestGracefulClose tests that a stream can be closed gracefully
func TestGracefulClose(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(0, 100),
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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	testRecord := []byte("test record data")
	offsetID, err := stream.IngestRecordOffset(testRecord)
	if err != nil {
		t.Fatalf("Failed to ingest record: %v", err)
	}

	if offsetID != 0 {
		t.Fatalf("Expected offset 0, got %d", offsetID)
	}

	err = stream.Close()
	if err != nil {
		t.Fatalf("Failed to close stream: %v", err)
	}

	writeCount := mockServer.GetWriteCount()
	maxOffset := mockServer.GetMaxOffsetSent()

	if writeCount != 1 {
		t.Fatalf("Expected write count 1, got %d", writeCount)
	}

	if maxOffset != 0 {
		t.Fatalf("Expected max offset 0, got %d", maxOffset)
	}

	t.Logf("✓ Successfully ingested record (offset=%d, writeCount=%d)", maxOffset, writeCount)
}

// TestIdempotentClose tests that close can be called multiple times
func TestIdempotentClose(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	err = stream.Close()
	if err != nil {
		t.Fatalf("First close failed: %v", err)
	}

	err = stream.Close()
	if err != nil {
		t.Fatalf("Second close failed: %v", err)
	}
}

// TestIngestAfterClose tests that ingesting after close returns an error
func TestIngestAfterClose(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	err = stream.Close()
	if err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	_, err = stream.IngestRecordOffset([]byte("test record data"))
	if err == nil {
		t.Fatal("Expected ingest after close to fail, but it succeeded")
	}
}

// TestIngestSingleRecord tests ingesting a single record and receiving acknowledgment
func TestIngestSingleRecord(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(0, 0), // Ack for offset 0
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	// Ingest a record
	testRecord := []byte("test record data")
	offsetID, err := stream.IngestRecordOffset(testRecord)
	if err != nil {
		t.Fatalf("Failed to ingest record: %v", err)
	}

	if offsetID != 0 {
		t.Fatalf("Expected offset 0, got %d", offsetID)
	}

	// Give the server time to process
	time.Sleep(100 * time.Millisecond)

	// Verify the mock server received it
	writeCount := mockServer.GetWriteCount()
	maxOffset := mockServer.GetMaxOffsetSent()

	if writeCount != 1 {
		t.Errorf("Expected write count 1, got %d", writeCount)
	}

	if maxOffset != 0 {
		t.Errorf("Expected max offset 0, got %d", maxOffset)
	}

	t.Logf("✓ Successfully ingested record at offset %d", offsetID)
}

// TestIngestMultipleRecords tests ingesting multiple records and receiving acknowledgments
func TestIngestMultipleRecords(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(0, 0), // Ack for offset 0
		RecordAckResponse(1, 0), // Ack for offset 1
		RecordAckResponse(2, 0), // Ack for offset 2
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	// Ingest multiple records
	numRecords := 3
	for i := 0; i < numRecords; i++ {
		testRecord := []byte(fmt.Sprintf("test record %d", i))
		offsetID, err := stream.IngestRecordOffset(testRecord)
		if err != nil {
			t.Fatalf("Failed to ingest record %d: %v", i, err)
		}

		if offsetID != int64(i) {
			t.Fatalf("Expected offset %d, got %d", i, offsetID)
		}

		t.Logf("✓ Ingested record %d at offset %d", i, offsetID)
	}

	// Give the server time to process
	time.Sleep(100 * time.Millisecond)

	// Verify the mock server received all records
	writeCount := mockServer.GetWriteCount()
	maxOffset := mockServer.GetMaxOffsetSent()

	if writeCount != uint64(numRecords) {
		t.Errorf("Expected write count %d, got %d", numRecords, writeCount)
	}

	if maxOffset != int64(numRecords-1) {
		t.Errorf("Expected max offset %d, got %d", numRecords-1, maxOffset)
	}

	t.Logf("✓ Successfully ingested %d records", numRecords)
}

// TestIngestBatchWithEmptyRecord checks that a batch can hold an empty []byte.
// Go passes a NULL pointer for an empty record, and the FFI must not build a
// slice from it.
func TestIngestBatchWithEmptyRecord(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(0, 0),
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
	options := &zerobus.StreamConfigurationOptions{MaxInflightRequests: 100, Recovery: false}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	offset, err := stream.IngestRecordsOffset([]interface{}{[]byte("record 1"), []byte{}})
	if err != nil || offset != 0 {
		t.Fatalf("batch with an empty record: offset=%d err=%v; want 0, nil", offset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestIngestEmptyProtoRecord checks that the single-record calls accept a
// zero-length protobuf record, which is how a message with every field unset
// encodes. The FFI rejects a NULL data pointer, so Go must pass a non-nil one.
func TestIngestEmptyProtoRecord(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(2, 0),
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
	options := &zerobus.StreamConfigurationOptions{MaxInflightRequests: 100, Recovery: false}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	if offset, err := stream.IngestRecordOffset([]byte{}); err != nil || offset != 0 {
		t.Fatalf("empty record: offset=%d err=%v; want 0, nil", offset, err)
	}
	if offset, err := stream.IngestRecordOffset([]byte(nil)); err != nil || offset != 1 {
		t.Fatalf("nil record: offset=%d err=%v; want 1, nil", offset, err)
	}
	if err := stream.IngestRecordNowait([]byte{}); err != nil {
		t.Fatalf("IngestRecordNowait with an empty record: %v", err)
	}

	// IngestRecordNowait queues in the background, so wait for the server to
	// receive all three before the flush.
	deadline := time.Now().Add(5 * time.Second)
	for mockServer.GetWriteCount() != 3 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := mockServer.GetWriteCount(); got != 3 {
		t.Fatalf("server received %d records; want 3", got)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

// TestIngestBatchRecords tests ingesting a batch of records
func TestIngestBatchRecords(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(0, 0), // Ack for the batch at offset 0
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	// Create a batch of records
	batch := []interface{}{
		[]byte("record 1"),
		[]byte("record 2"),
		[]byte("record 3"),
		[]byte("record 4"),
		[]byte("record 5"),
	}

	// Ingest the batch
	offsetID, err := stream.IngestRecordsOffset(batch)
	if err != nil {
		t.Fatalf("Failed to ingest batch: %v", err)
	}

	if offsetID != 0 {
		t.Fatalf("Expected offset 0, got %d", offsetID)
	}

	// Give the server time to process
	time.Sleep(100 * time.Millisecond)

	// Verify the mock server received all records
	writeCount := mockServer.GetWriteCount()
	maxOffset := mockServer.GetMaxOffsetSent()

	if writeCount != uint64(len(batch)) {
		t.Errorf("Expected write count %d, got %d", len(batch), writeCount)
	}

	if maxOffset != 0 {
		t.Errorf("Expected max offset 0, got %d", maxOffset)
	}

	t.Logf("✓ Successfully ingested batch of %d records at offset %d", len(batch), offsetID)
}

// TestIngestRecordNowait tests that IngestRecordNowait returns immediately and the
// record is eventually delivered to the server.
func TestIngestRecordNowait(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_nowait", 0),
		RecordAckResponse(0, 0),
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	err = stream.IngestRecordNowait([]byte("nowait proto record"))
	if err != nil {
		t.Fatalf("IngestRecordNowait returned unexpected error: %v", err)
	}

	// Give the background task time to queue and the server time to receive the record.
	time.Sleep(300 * time.Millisecond)

	if writeCount := mockServer.GetWriteCount(); writeCount != 1 {
		t.Errorf("Expected write count 1, got %d", writeCount)
	}

	t.Log("✓ IngestRecordNowait: record delivered to server")
}

// TestIngestRecordNowaitJSON tests IngestRecordNowait with a JSON payload.
func TestIngestRecordNowaitJSON(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_nowait_json", 0),
		RecordAckResponse(0, 0),
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
		RecordType:          zerobus.RecordTypeJson,
	}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	err = stream.IngestRecordNowait(`{"id": 1, "message": "hello"}`)
	if err != nil {
		t.Fatalf("IngestRecordNowait (JSON) returned unexpected error: %v", err)
	}

	time.Sleep(300 * time.Millisecond)

	if writeCount := mockServer.GetWriteCount(); writeCount != 1 {
		t.Errorf("Expected write count 1, got %d", writeCount)
	}

	t.Log("✓ IngestRecordNowait (JSON): record delivered to server")
}

// TestIngestNowaitRejectsAtTheCall checks that the nowait calls return the error
// of the blocking calls for input the stream rejects, instead of returning nil
// while the background task drops the records.
func TestIngestNowaitRejectsAtTheCall(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_nowait_rejects", 0),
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
		Recovery:            false,
	}
	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	requireRejected := func(err error, want string) {
		t.Helper()
		zerr := asZerobusError(t, err)
		if zerr.IsRetryable || !strings.Contains(zerr.Message, want) {
			t.Errorf("got %q (retryable=%v), want a non-retryable error containing %q", zerr.Message, zerr.IsRetryable, want)
		}
	}

	// Two records of 6 MiB are over the default payload limit of 10,420,224 bytes.
	half := make([]byte, 6*1024*1024)
	requireRejected(
		stream.IngestRecordsNowait([]interface{}{half, half}),
		"Ingest payload too large: 12582912 bytes after record 1 exceeds the configured limit of 10420224 bytes",
	)
	requireRejected(
		stream.IngestRecordNowait(make([]byte, 10420225)),
		"Ingest payload too large: 10420225 bytes exceeds the configured limit of 10420224 bytes",
	)
	// A JSON payload on a protobuf stream.
	requireRejected(stream.IngestRecordNowait(`{"id": 1}`), "Record type does not match stream configuration")
	requireRejected(
		stream.IngestRecordsNowait([]interface{}{`{"id": 1}`}),
		"Record type does not match stream configuration",
	)

	// Nothing was queued, so nothing reaches the server.
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if writeCount := mockServer.GetWriteCount(); writeCount != 0 {
		t.Errorf("Expected write count 0, got %d", writeCount)
	}
}

// requireNULRejected checks that a JSON record with a NUL byte was rejected as
// non-retryable. C.CString would have cut it at the NUL and sent the prefix.
func requireNULRejected(t *testing.T, err error, want string) {
	t.Helper()
	zerr := asZerobusError(t, err)
	if zerr.IsRetryable || !strings.Contains(zerr.Message, want) {
		t.Errorf("got %q (retryable=%v), want a non-retryable error containing %q", zerr.Message, zerr.IsRetryable, want)
	}
}

func TestIngestJSONWithNULIsRejected(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_json_nul", 0),
		RecordAckResponse(0, 0),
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
		Recovery:            false,
		RecordType:          zerobus.RecordTypeJson,
	}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	tests := []struct {
		name   string
		ingest func() error
		want   string
	}{
		{"IngestRecordOffset, NUL in the middle", func() error {
			_, err := stream.IngestRecordOffset("{\"id\":1}\x00{\"id\":2}")
			return err
		}, "JSON record contains a NUL byte"},
		{"IngestRecord, NUL at the start", func() error {
			_, err := stream.IngestRecord("\x00{\"id\":1}")
			return err
		}, "JSON record contains a NUL byte"},
		{"IngestRecordNowait", func() error {
			return stream.IngestRecordNowait("{\"id\":1}\x00")
		}, "JSON record contains a NUL byte"},
		{"IngestRecordsOffset, NUL in a later record", func() error {
			_, err := stream.IngestRecordsOffset([]interface{}{`{"id":1}`, "{\"id\":2}\x00garbage"})
			return err
		}, "JSON record 1 contains a NUL byte"},
		{"IngestRecordsOffset, two bad records", func() error {
			_, err := stream.IngestRecordsOffset([]interface{}{`{"id":1}`, "\x00", "\x00"})
			return err
		}, "JSON record 1 contains a NUL byte"},
		{"IngestRecordsNowait, NUL in the first record", func() error {
			return stream.IngestRecordsNowait([]interface{}{"\x00", `{"id":2}`})
		}, "JSON record 0 contains a NUL byte"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireNULRejected(t, tt.ingest(), tt.want)
		})
	}

	// The rejected calls queued nothing, so the first valid batch gets offset 0.
	// An escaped NUL (\u0000 in the JSON text) is valid and must pass.
	offset, err := stream.IngestRecordsOffset([]interface{}{`{"id":1}`, `{"m":"\u0000"}`})
	if err != nil || offset != 0 {
		t.Fatalf("valid batch: offset=%d err=%v; want 0, nil", offset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	if writeCount := mockServer.GetWriteCount(); writeCount != 2 {
		t.Errorf("Expected write count 2, got %d", writeCount)
	}
}

// TestCreateWithNULIsRejected checks that a NUL byte in a create-time string
// fails before any native call. C.CString would cut the string at the NUL, so the
// stream could open for the prefix of the table name.
func TestCreateWithNULIsRejected(t *testing.T) {
	if _, err := zerobus.NewZerobusSdk("http://localhost:1\x00x", "https://mock-uc.com"); err != nil {
		requireNULRejected(t, err, "endpoint must not contain a NUL byte")
	} else {
		t.Error("an endpoint with a NUL byte must be rejected")
	}
	if _, err := zerobus.NewZerobusSdk("http://localhost:1", "https://mock-uc.com\x00x"); err != nil {
		requireNULRejected(t, err, "Unity Catalog URL must not contain a NUL byte")
	} else {
		t.Error("a Unity Catalog URL with a NUL byte must be rejected")
	}

	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("Failed to create SDK: %v", err)
	}
	defer sdk.Free()

	token, err := zerobus.NewFederatedToken(func() (string, error) { return "idp-token", nil })
	if err != nil {
		t.Fatalf("Failed to build federated token: %v", err)
	}
	options := zerobus.DefaultStreamConfigurationOptions()
	options.RecordType = zerobus.RecordTypeJson
	options.Recovery = false
	nulTable := zerobus.TableProperties{TableName: testTableName + "\x00_other"}
	table := zerobus.TableProperties{TableName: testTableName}
	arrowOptions := zerobus.DefaultArrowStreamConfigurationOptions()
	// Any non-empty schema: the NUL check runs before the schema is read.
	schema := []byte{0}

	tests := []struct {
		name   string
		create func() error
		want   string
	}{
		{"CreateStream, table name", func() error {
			_, err := sdk.CreateStream(nulTable, "id", "secret", options)
			return err
		}, "table name must not contain a NUL byte"},
		{"CreateStream, client secret", func() error {
			_, err := sdk.CreateStream(table, "id", "sec\x00ret", options)
			return err
		}, "client secret must not contain a NUL byte"},
		{"CreateStreamWithHeadersProvider", func() error {
			_, err := sdk.CreateStreamWithHeadersProvider(nulTable, &TestHeadersProvider{}, options)
			return err
		}, "table name must not contain a NUL byte"},
		{"CreateStreamWithFederatedToken", func() error {
			_, err := sdk.CreateStreamWithFederatedToken(nulTable, token, options)
			return err
		}, "table name must not contain a NUL byte"},
		{"CreateArrowStream, client ID", func() error {
			_, err := sdk.CreateArrowStream(testTableName, schema, "i\x00d", "secret", arrowOptions)
			return err
		}, "client ID must not contain a NUL byte"},
		{"CreateArrowStreamWithHeadersProvider", func() error {
			_, err := sdk.CreateArrowStreamWithHeadersProvider(nulTable.TableName, schema, &TestHeadersProvider{}, arrowOptions)
			return err
		}, "table name must not contain a NUL byte"},
		{"CreateArrowStreamWithFederatedToken", func() error {
			_, err := sdk.CreateArrowStreamWithFederatedToken(nulTable.TableName, schema, token, arrowOptions)
			return err
		}, "table name must not contain a NUL byte"},
		{"CreatePersistentStream", func() error {
			_, err := sdk.CreatePersistentStream(nulTable, "id", "secret", options)
			return err
		}, "table name must not contain a NUL byte"},
		{"ResumePersistentStream, stream ID", func() error {
			_, err := sdk.ResumePersistentStream(table, "stream\x00id", "id", "secret", options)
			return err
		}, "resume stream ID must not contain a NUL byte"},
		{"ResumePersistentStreamWithHeadersProvider", func() error {
			_, err := sdk.ResumePersistentStreamWithHeadersProvider(nulTable, "stream-id", &TestHeadersProvider{}, options)
			return err
		}, "table name must not contain a NUL byte"},
		{"ResumePersistentStreamWithHeadersProvider, stream ID", func() error {
			_, err := sdk.ResumePersistentStreamWithHeadersProvider(table, "stream\x00id", &TestHeadersProvider{}, options)
			return err
		}, "resume stream ID must not contain a NUL byte"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			requireNULRejected(t, tt.create(), tt.want)
		})
	}

	if n := mockServer.GetCreateCount(); n != 0 {
		t.Errorf("a rejected create must not open a stream; got %d CreateStream calls", n)
	}
	if n := mockServer.GetPersistentOpenCount(); n != 0 {
		t.Errorf("a rejected create must not open a stream; got %d persistent opens", n)
	}
}

// TestIngestRecordNowaitInvalidPayload tests that IngestRecordNowait rejects invalid payload types.
func TestIngestRecordNowaitInvalidPayload(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_nowait_invalid", 0),
	})

	time.Sleep(200 * time.Millisecond)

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
		Recovery:            false,
	}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, &TestHeadersProvider{}, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	err = stream.IngestRecordNowait(12345) // invalid type
	if err == nil {
		t.Fatal("Expected error for invalid payload type, got nil")
	}

	t.Logf("✓ IngestRecordNowait correctly rejected invalid payload: %v", err)
}

// TestIngestRecordsAfterClose tests that batch ingesting after close returns an error
func TestIngestRecordsAfterClose(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	defer grpcServer.Stop()

	mockServer.InjectResponses(testTableName, []MockResponse{
		CreateStreamResponse("test_stream_batch_after_close", 0),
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
		Recovery:            false,
	}

	headersProvider := &TestHeadersProvider{}

	stream, err := sdk.CreateStreamWithHeadersProvider(tableProps, headersProvider, options)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}

	err = stream.Close()
	if err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	batch := []interface{}{[]byte("record 1"), []byte("record 2")}
	_, err = stream.IngestRecordsOffset(batch)
	if err == nil {
		t.Fatal("Expected ingest after close to fail, but it succeeded")
	}
}
