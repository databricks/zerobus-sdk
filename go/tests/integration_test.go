package tests

import (
	"errors"
	"fmt"
	"os"
	"os/signal"
	"reflect"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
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

// ackChannelCallback forwards each AckCallback call to a channel, so a test
// can wait for it with a bound. onAck, if set, runs first; it may block or
// panic (a panic skips the forward).
type ackChannelCallback struct {
	acks   chan int64
	errors chan ErrorRecord
	onAck  func(offset int64)
}

func newAckChannelCallback() *ackChannelCallback {
	return &ackChannelCallback{
		acks:   make(chan int64, 100),
		errors: make(chan ErrorRecord, 100),
	}
}

func (c *ackChannelCallback) OnAck(offset int64) {
	if c.onAck != nil {
		c.onAck(offset)
	}
	c.acks <- offset
}

func (c *ackChannelCallback) OnError(offset int64, err error) {
	c.errors <- ErrorRecord{OffsetID: offset, ErrorMessage: err.Error(), Err: err}
}

// receiveN waits for n values from ch, failing after 5 seconds.
func receiveN[T any](t *testing.T, ch <-chan T, n int, what string) []T {
	t.Helper()
	got := make([]T, 0, n)
	deadline := time.After(5 * time.Second)
	for len(got) < n {
		select {
		case v := <-ch:
			got = append(got, v)
		case <-deadline:
			t.Fatalf("timed out waiting for %s: got %d of %d", what, len(got), n)
		}
	}
	return got
}

// drain returns the values already in ch, without waiting.
func drain[T any](ch <-chan T) []T {
	var got []T
	for {
		select {
		case v := <-ch:
			got = append(got, v)
		default:
			return got
		}
	}
}

func offsetRange(from, to int64) []int64 {
	var offsets []int64
	for i := from; i < to; i++ {
		offsets = append(offsets, i)
	}
	return offsets
}

// ackResponses returns a create response and one RecordAck per offset.
func ackResponses(records int) []MockResponse {
	responses := []MockResponse{CreateStreamResponse("test_stream_1", 0)}
	for i := 0; i < records; i++ {
		responses = append(responses, RecordAckResponse(int64(i), 0))
	}
	return responses
}

// startAckCallbackSdk starts a mock server with the given responses per
// table and an SDK pointed at it; both are released when the test ends.
func startAckCallbackSdk(t *testing.T, responses map[string][]MockResponse) *zerobus.ZerobusSdk {
	t.Helper()
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)
	for table, tableResponses := range responses {
		mockServer.InjectResponses(table, tableResponses)
	}
	sdk, err := zerobus.NewZerobusSdk(serverURL, "https://mock-uc.com")
	if err != nil {
		t.Fatalf("Failed to create SDK: %v", err)
	}
	t.Cleanup(sdk.Free)
	return sdk
}

// createAckStream creates a headers-provider stream with cb as its
// AckCallback; configure, if set, adjusts the default options first.
func createAckStream(
	t *testing.T,
	sdk *zerobus.ZerobusSdk,
	table string,
	cb zerobus.AckCallback,
	configure func(*zerobus.StreamConfigurationOptions),
) *zerobus.ZerobusStream {
	t.Helper()
	options := zerobus.DefaultStreamConfigurationOptions()
	options.AckCallback = cb
	if configure != nil {
		configure(options)
	}
	stream, err := sdk.CreateStreamWithHeadersProvider(
		zerobus.TableProperties{TableName: table, DescriptorProto: CreateTestDescriptorProto()},
		&TestHeadersProvider{},
		options,
	)
	if err != nil {
		t.Fatalf("Failed to create stream: %v", err)
	}
	t.Cleanup(func() { stream.Close() })
	return stream
}

func ingestRecords(t *testing.T, stream *zerobus.ZerobusStream, from, to int64) {
	t.Helper()
	for i := from; i < to; i++ {
		offset, err := stream.IngestRecordOffset([]byte(fmt.Sprintf("record %d", i)))
		if err != nil {
			t.Fatalf("Failed to ingest record %d: %v", i, err)
		}
		if offset != i {
			t.Fatalf("Expected offset %d, got %d", i, offset)
		}
	}
}

// closeWithin closes stream on another goroutine and fails unless Close
// returns within limit.
func closeWithin(t *testing.T, stream *zerobus.ZerobusStream, limit time.Duration) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- stream.Close() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		t.Fatalf("Close did not return within %v", limit)
		return nil
	}
}

// TestAckCallbackReceivesEachAckInOrder: one OnAck per record, in offset
// order, and no OnError.
func TestAckCallbackReceivesEachAckInOrder(t *testing.T) {
	const records = 10
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(records)})
	cb := newAckChannelCallback()
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	ingestRecords(t, stream, 0, records)
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	acks := receiveN(t, cb.acks, records, "OnAck calls")
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)

	if want := offsetRange(0, records); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
	if errs := drain(cb.errors); len(errs) != 0 {
		t.Fatalf("unexpected OnError calls: %v", errs)
	}
}

// TestAckCallbackBatchGetsOneAck: a batch ingest gets one OnAck, with the
// batch's offset.
func TestAckCallbackBatchGetsOneAck(t *testing.T) {
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(1)})
	cb := newAckChannelCallback()
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	offset, err := stream.IngestRecordsOffset([]interface{}{
		[]byte("record 1"), []byte("record 2"), []byte("record 3"),
	})
	if err != nil || offset != 0 {
		t.Fatalf("IngestRecordsOffset = %d, %v; want 0, nil", offset, err)
	}
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	acks := receiveN(t, cb.acks, 1, "the batch OnAck")
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)
	if !reflect.DeepEqual(acks, []int64{0}) {
		t.Fatalf("OnAck offsets = %v, want [0]", acks)
	}
}

// TestAckCallbackOAuthStreamDelivers: a stream created with a client secret
// (the OAuth create path) delivers each OnAck to the callback, in offset order.
func TestAckCallbackOAuthStreamDelivers(t *testing.T) {
	mockServer, serverURL, grpcServer, err := StartMockServer()
	if err != nil {
		t.Fatalf("Failed to start mock server: %v", err)
	}
	t.Cleanup(grpcServer.Stop)
	mockServer.InjectResponses(testTableName, ackResponses(2))
	tokenMock := NewMockTokenServer()
	t.Cleanup(tokenMock.Close)
	sdk, err := zerobus.NewZerobusSdk(serverURL, tokenMock.URL)
	if err != nil {
		t.Fatalf("Failed to create SDK: %v", err)
	}
	t.Cleanup(sdk.Free)

	cb := newAckChannelCallback()
	options := zerobus.DefaultStreamConfigurationOptions()
	options.AckCallback = cb
	stream, err := sdk.CreateStream(
		zerobus.TableProperties{TableName: testTableName, DescriptorProto: CreateTestDescriptorProto()},
		"test-client-id", "test-client-secret", options,
	)
	if err != nil {
		t.Fatalf("CreateStream failed: %v", err)
	}
	t.Cleanup(func() { stream.Close() })

	ingestRecords(t, stream, 0, 2)
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	acks := receiveN(t, cb.acks, 2, "OnAck calls")
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)
	if want := offsetRange(0, 2); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
}

// TestAckCallbackOnErrorReportsEachPendingRecord: a stream failure without
// recovery reports every pending record through OnError, with its offset and
// a non-retryable *ZerobusError.
func TestAckCallbackOnErrorReportsEachPendingRecord(t *testing.T) {
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: {
		CreateStreamResponse("test_stream_1", 0),
		// The server fails on the first record. The delay keeps the stream open
		// while the later ingests land, so several records are pending.
		ErrorResponse(codes.InvalidArgument, "bad record", 200),
	}})
	cb := newAckChannelCallback()
	stream := createAckStream(t, sdk, testTableName, cb, func(o *zerobus.StreamConfigurationOptions) {
		o.Recovery = false
	})

	// Every accepted record is pending: the server acks none of them.
	var accepted []int64
	for i := 0; i < 3; i++ {
		offset, err := stream.IngestRecordOffset([]byte(fmt.Sprintf("record %d", i)))
		if err != nil {
			if i == 0 {
				t.Fatalf("Failed to ingest the first record: %v", err)
			}
			break // The stream already failed; later records are rejected.
		}
		accepted = append(accepted, offset)
	}
	if len(accepted) < 2 {
		t.Fatalf("want at least 2 pending records, got %d", len(accepted))
	}
	if err := stream.Flush(); err == nil {
		t.Fatal("Flush must fail after the stream error")
	}
	// Wait before Close: the failure already marked the stream closed, so
	// Close doesn't drain the callbacks, and freeing the stream drops the
	// queued ones.
	errs := receiveN(t, cb.errors, len(accepted), "OnError calls")
	stream.Close()
	errs = append(errs, drain(cb.errors)...)
	offsets := make([]int64, 0, len(errs))
	for _, e := range errs {
		offsets = append(offsets, e.OffsetID)
		if !strings.Contains(e.ErrorMessage, "mock response indicated stop") {
			t.Errorf("OnError(%d) message = %q", e.OffsetID, e.ErrorMessage)
		}
		var zerr *zerobus.ZerobusError
		if !errors.As(e.Err, &zerr) || zerr.IsRetryable {
			t.Errorf("OnError(%d) error = %#v, want a non-retryable *ZerobusError", e.OffsetID, e.Err)
		}
	}
	sort.Slice(offsets, func(i, j int) bool { return offsets[i] < offsets[j] })
	if !reflect.DeepEqual(offsets, accepted) {
		t.Fatalf("OnError offsets = %v, want each accepted offset %v once", offsets, accepted)
	}
	if acks := drain(cb.acks); len(acks) != 0 {
		t.Fatalf("unexpected OnAck calls: %v", acks)
	}
}

// TestAckCallbackPanicDoesNotBreakStream: a panic in OnAck is recovered; the
// later acks, Flush and Close still work.
func TestAckCallbackPanicDoesNotBreakStream(t *testing.T) {
	const records = 5
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(records)})
	cb := newAckChannelCallback()
	var panicked atomic.Bool
	cb.onAck = func(int64) {
		if panicked.CompareAndSwap(false, true) {
			panic("OnAck test panic")
		}
	}
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	ingestRecords(t, stream, 0, records)
	if err := stream.Flush(); err != nil {
		t.Fatalf("Flush failed: %v", err)
	}
	acks := receiveN(t, cb.acks, records-1, "OnAck calls after the panic")
	if err := stream.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	acks = append(acks, drain(cb.acks)...)
	if want := offsetRange(1, records); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets after the panic = %v, want %v", acks, want)
	}
}

// TestAckCallbackBlockedPastWaitBudget: with a callback blocked past
// CallbackMaxWaitTimeMs, Close returns, and no queued callback starts after.
//
// Nothing waits on Flush while the callback blocks: a blocked callback can
// stall Flush (a known core limit). One server ack covers all 3 records, so
// all 3 callbacks are queued before the first one blocks. The control run
// releases the callback before Close and must see all 3, which proves the
// other 2 were queued behind the blocked one.
func TestAckCallbackBlockedPastWaitBudget(t *testing.T) {
	for _, releaseBeforeClose := range []bool{true, false} {
		name := "close while blocked"
		if releaseBeforeClose {
			name = "control: release before close"
		}
		t.Run(name, func(t *testing.T) {
			const records = 3
			sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: {
				CreateStreamResponse("test_stream_1", 0),
				RecordAckResponse(records-1, 0),
			}})
			cb := newAckChannelCallback()
			entered, release := make(chan struct{}), make(chan struct{})
			var closeReturned atomic.Bool
			var lateCalls atomic.Int32
			var first atomic.Bool
			cb.onAck = func(int64) {
				if closeReturned.Load() {
					lateCalls.Add(1)
				}
				if first.CompareAndSwap(false, true) {
					close(entered)
					<-release
				}
			}
			var releaseOnce sync.Once
			releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
			defer releaseCallback()
			stream := createAckStream(t, sdk, testTableName, cb, func(o *zerobus.StreamConfigurationOptions) {
				wait := uint64(200)
				o.CallbackMaxWaitTimeMs = &wait
			})

			ingestRecords(t, stream, 0, records)
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("the first OnAck did not start")
			}
			if releaseBeforeClose {
				releaseCallback()
				acks := receiveN(t, cb.acks, records, "OnAck calls after the release")
				if want := offsetRange(0, records); !reflect.DeepEqual(acks, want) {
					t.Fatalf("OnAck offsets = %v, want %v", acks, want)
				}
			}
			if err := closeWithin(t, stream, 2*time.Second); err != nil {
				t.Fatalf("Close failed: %v", err)
			}
			closeReturned.Store(true)
			releaseCallback()
			// Let a queued callback start, if one would.
			time.Sleep(300 * time.Millisecond)
			if n := lateCalls.Load(); n != 0 {
				t.Fatalf("%d OnAck calls started after Close returned", n)
			}
			// Later calls on the closed stream fail with the closed error.
			if _, err := stream.IngestRecordOffset([]byte("late record")); err == nil {
				t.Fatal("IngestRecordOffset after Close succeeded")
			}
			if err := stream.Flush(); err == nil {
				t.Fatal("Flush after Close succeeded")
			}
			if err := stream.WaitForOffset(0); err == nil {
				t.Fatal("WaitForOffset after Close succeeded")
			}
		})
	}
}

// TestAckCallbackCloseFromCallbackDuringClose: an OnAck calls Close while
// another goroutine is in Close and waits for that callback. Both calls return
// (the callback's Close at once, with nil), and the outer Close returns after
// the callback does.
func TestAckCallbackCloseFromCallbackDuringClose(t *testing.T) {
	const records = 1
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: {
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(records-1, 0),
	}})
	var stream atomic.Pointer[zerobus.ZerobusStream]
	entered, callerReady := make(chan struct{}), make(chan struct{})
	innerClose := make(chan error, 1)
	var first atomic.Bool
	cb := &nowaitLoopCallback{onAck: func(int64) {
		if !first.CompareAndSwap(false, true) {
			return
		}
		close(entered)
		// Wait until the outer Close is in progress, so the callback's Close is
		// not the first one.
		<-callerReady
		innerClose <- stream.Load().Close()
	}}
	forever := zerobus.CallbackWaitForever
	s := createAckStream(t, sdk, testTableName, cb, func(o *zerobus.StreamConfigurationOptions) {
		o.CallbackMaxWaitTimeMs = &forever
	})
	stream.Store(s)
	ingestRecords(t, s, 0, records)

	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the OnAck did not start")
	}
	outerClose := make(chan error, 1)
	go func() { outerClose <- s.Close() }()
	// No hook shows when the outer Close is waiting for the callback; give it
	// time to get there.
	time.Sleep(100 * time.Millisecond)
	close(callerReady)

	select {
	case err := <-innerClose:
		if err != nil {
			t.Fatalf("Close from the callback failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Close from the callback did not return while another Close waited for it")
	}
	select {
	case err := <-outerClose:
		if err != nil {
			t.Fatalf("outer Close failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the outer Close did not return after the callback returned")
	}
}

// TestAckCallbackCloseDrainsPendingCallbacks: with the default wait, Close
// returns only after every pending callback has run.
func TestAckCallbackCloseDrainsPendingCallbacks(t *testing.T) {
	const records = 5
	// One server ack covers all records, so Close's flush never waits behind
	// a blocked callback.
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: {
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(records-1, 0),
	}})
	cb := newAckChannelCallback()
	gate := make(chan struct{})
	cb.onAck = func(int64) { <-gate }
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	ingestRecords(t, stream, 0, records)
	closeDone := make(chan error, 1)
	go func() { closeDone <- stream.Close() }()

	var acks []int64
	for i := 0; i < records; i++ {
		// Give Close the time to return early, if it would.
		time.Sleep(50 * time.Millisecond)
		select {
		case err := <-closeDone:
			t.Fatalf("Close returned (%v) with %d of %d callbacks run", err, i, records)
		default:
		}
		select {
		case gate <- struct{}{}:
		case <-time.After(5 * time.Second):
			t.Fatalf("OnAck %d did not start", i)
		}
		acks = append(acks, receiveN(t, cb.acks, 1, fmt.Sprintf("OnAck %d", i))...)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the last callback")
	}
	if want := offsetRange(0, records); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
}

// TestAckCallbackConcurrentCloseReturnsAtOnce: a second Close made while the
// first one waits for callbacks returns nil at once. The first Close still
// waits, and no callback starts after it returns.
func TestAckCallbackConcurrentCloseReturnsAtOnce(t *testing.T) {
	const records = 3
	// One server ack covers all records, so both callbacks after the first
	// are queued behind it, and Close's flush never waits behind it.
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: {
		CreateStreamResponse("test_stream_1", 0),
		RecordAckResponse(records-1, 0),
	}})
	cb := newAckChannelCallback()
	entered, release := make(chan struct{}), make(chan struct{})
	var closeReturned atomic.Bool
	var lateCalls atomic.Int32
	var first atomic.Bool
	cb.onAck = func(int64) {
		if closeReturned.Load() {
			lateCalls.Add(1)
		}
		if first.CompareAndSwap(false, true) {
			close(entered)
			<-release
		}
	}
	var releaseOnce sync.Once
	releaseCallback := func() { releaseOnce.Do(func() { close(release) }) }
	defer releaseCallback()
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	ingestRecords(t, stream, 0, records)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the first OnAck did not start")
	}
	firstDone := make(chan error, 1)
	go func() {
		err := stream.Close()
		closeReturned.Store(true)
		firstDone <- err
	}()
	// No hook shows when the first Close is inside its callback wait; give
	// it time to get there before the second Close starts.
	time.Sleep(100 * time.Millisecond)
	secondDone := make(chan error, 1)
	go func() { secondDone <- stream.Close() }()
	select {
	case err := <-secondDone:
		if err != nil {
			t.Fatalf("second Close = %v, want nil", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a second Close waited for the first one's callback")
	}
	select {
	case err := <-firstDone:
		t.Fatalf("the first Close returned (%v) while a callback was still pending", err)
	case <-time.After(300 * time.Millisecond):
	}

	releaseCallback()
	select {
	case err := <-firstDone:
		if err != nil {
			t.Fatalf("Close failed: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Close did not return after the callback was released")
	}
	if n := lateCalls.Load(); n != 0 {
		t.Fatalf("%d OnAck calls started after a Close returned", n)
	}
	if acks, want := drain(cb.acks), offsetRange(0, records); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
}

// TestAckCallbacksAreIsolatedPerStream: each stream's callback gets only its
// own acks, also after the other stream is closed.
func TestAckCallbacksAreIsolatedPerStream(t *testing.T) {
	const tableA = "test_catalog.test_schema.table_a"
	const tableB = "test_catalog.test_schema.table_b"
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{
		tableA: ackResponses(2),
		tableB: ackResponses(5),
	})
	cbA, cbB := newAckChannelCallback(), newAckChannelCallback()
	streamA := createAckStream(t, sdk, tableA, cbA, nil)
	streamB := createAckStream(t, sdk, tableB, cbB, nil)

	ingestRecords(t, streamA, 0, 2)
	ingestRecords(t, streamB, 0, 4)
	for _, stream := range []*zerobus.ZerobusStream{streamA, streamB} {
		if err := stream.Flush(); err != nil {
			t.Fatalf("Flush failed: %v", err)
		}
	}
	acksA := receiveN(t, cbA.acks, 2, "stream A acks")
	acksB := receiveN(t, cbB.acks, 4, "stream B acks")
	if err := streamA.Close(); err != nil {
		t.Fatalf("Close A failed: %v", err)
	}

	ingestRecords(t, streamB, 4, 5)
	if err := streamB.Flush(); err != nil {
		t.Fatalf("Flush B failed: %v", err)
	}
	acksB = append(acksB, receiveN(t, cbB.acks, 1, "stream B's last ack")...)
	if err := streamB.Close(); err != nil {
		t.Fatalf("Close B failed: %v", err)
	}
	acksA = append(acksA, drain(cbA.acks)...)
	acksB = append(acksB, drain(cbB.acks)...)

	if want := offsetRange(0, 2); !reflect.DeepEqual(acksA, want) {
		t.Fatalf("stream A acks = %v, want %v", acksA, want)
	}
	if want := offsetRange(0, 5); !reflect.DeepEqual(acksB, want) {
		t.Fatalf("stream B acks = %v, want %v", acksB, want)
	}
}

// TestAckCallbackAfterClose: Close is idempotent, ingest after Close fails,
// and no callback runs after the first Close returned.
func TestAckCallbackAfterClose(t *testing.T) {
	const records = 3
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(records)})
	cb := newAckChannelCallback()
	var closeReturned atomic.Bool
	var lateCalls atomic.Int32
	cb.onAck = func(int64) {
		if closeReturned.Load() {
			lateCalls.Add(1)
		}
	}
	stream := createAckStream(t, sdk, testTableName, cb, nil)

	ingestRecords(t, stream, 0, records)
	if err := stream.Close(); err != nil {
		t.Fatalf("First close failed: %v", err)
	}
	closeReturned.Store(true)
	if err := stream.Close(); err != nil {
		t.Fatalf("Second close failed: %v", err)
	}
	if _, err := stream.IngestRecordOffset([]byte("late record")); err == nil {
		t.Fatal("Expected ingest after close to fail, but it succeeded")
	}
	// Let a late callback land, if one would.
	time.Sleep(200 * time.Millisecond)
	if n := lateCalls.Load(); n != 0 {
		t.Fatalf("%d OnAck calls ran after Close returned", n)
	}
	// Close waited for the pending callbacks.
	if acks, want := drain(cb.acks), offsetRange(0, records); !reflect.DeepEqual(acks, want) {
		t.Fatalf("OnAck offsets = %v, want %v", acks, want)
	}
}

// nowaitLoopCallback runs onAck for each ack and drops errors. It never blocks
// on a channel, so Close's callback drain is not held up by a full buffer.
type nowaitLoopCallback struct{ onAck func(offset int64) }

func (c *nowaitLoopCallback) OnAck(offset int64)   { c.onAck(offset) }
func (c *nowaitLoopCallback) OnError(int64, error) {}

// TestAckCallbackNowaitDuringClose: an AckCallback calls IngestRecordNowait in
// a loop while another goroutine closes the stream. Close returns, the
// callback's loop ends with a stream-closed error, and a later call fails the
// same way.
func TestAckCallbackNowaitDuringClose(t *testing.T) {
	const records = 3
	const nowaitBeforeClose = 100
	// Ack budget for the Nowait records the loop queues before Close marks the
	// stream closed, so Close's flush can finish.
	const ackBudget = 100000
	sdk := startAckCallbackSdk(t, map[string][]MockResponse{testTableName: ackResponses(records + ackBudget)})
	var stream atomic.Pointer[zerobus.ZerobusStream]
	var nowaitOK atomic.Int64
	ready := make(chan struct{})
	loopErr := make(chan error, 1)
	cb := &nowaitLoopCallback{onAck: func(int64) {
		s := stream.Load()
		for {
			if err := s.IngestRecordNowait([]byte("from callback")); err != nil {
				select {
				case loopErr <- err:
				default:
				}
				return
			}
			if nowaitOK.Add(1) == nowaitBeforeClose {
				close(ready)
			}
		}
	}}
	s := createAckStream(t, sdk, testTableName, cb, nil)
	stream.Store(s)
	ingestRecords(t, s, 0, records)

	select {
	case <-ready:
	case <-time.After(5 * time.Second):
		t.Fatal("the callback's IngestRecordNowait calls did not start")
	}
	if err := closeWithin(t, s, 5*time.Second); err != nil {
		t.Fatalf("Close failed: %v", err)
	}

	checkClosedError := func(what string, err error) {
		t.Helper()
		var zerr *zerobus.ZerobusError
		if !errors.As(err, &zerr) || zerr.IsRetryable {
			t.Fatalf("%s: want a non-retryable *ZerobusError, got %v", what, err)
		}
	}
	select {
	case err := <-loopErr:
		checkClosedError("callback IngestRecordNowait during Close", err)
	case <-time.After(5 * time.Second):
		t.Fatal("the callback loop did not end after Close")
	}
	checkClosedError("IngestRecordNowait after Close", s.IngestRecordNowait([]byte("late record")))
}
