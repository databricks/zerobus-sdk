package main

import (
	"log"
	"os"
	"sync/atomic"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// ackTracker counts acknowledged records. The SDK calls it from a background
// thread, so it only touches atomic state and returns quickly.
type ackTracker struct {
	acked  atomic.Int64 // highest acknowledged offset + 1
	failed atomic.Int64
}

func (t *ackTracker) OnAck(offset int64) {
	t.acked.Store(offset + 1)
}

func (t *ackTracker) OnError(offset int64, message string) {
	t.failed.Add(1)
	log.Printf("Record at offset %d failed: %s", offset, message)
}

func main() {
	// Get configuration from environment.
	serverEndpoint := os.Getenv("ZEROBUS_SERVER_ENDPOINT")
	workspaceURL := os.Getenv("DATABRICKS_WORKSPACE_URL")
	clientID := os.Getenv("DATABRICKS_CLIENT_ID")
	clientSecret := os.Getenv("DATABRICKS_CLIENT_SECRET")
	tableName := os.Getenv("ZEROBUS_TABLE_NAME")

	if serverEndpoint == "" || workspaceURL == "" || clientID == "" || clientSecret == "" || tableName == "" {
		log.Fatal("Missing required environment variables")
	}

	// WithApplicationName is optional. It appends an application identifier to
	// the Go SDK user-agent sent to Zerobus.
	sdk, err := zerobus.NewZerobusSdkWithOptions(
		serverEndpoint,
		workspaceURL,
		zerobus.WithApplicationName("my-app/1.0"),
	)
	if err != nil {
		log.Fatalf("Failed to create SDK: %v", err)
	}
	defer sdk.Free()

	// The ack callback (Beta) reports acknowledgments in the background.
	tracker := &ackTracker{}
	options := zerobus.DefaultStreamConfigurationOptions()
	options.RecordType = zerobus.RecordTypeJson
	options.AckCallback = tracker

	stream, err := sdk.CreateStream(
		zerobus.TableProperties{
			TableName:       tableName,
			DescriptorProto: nil, // Not needed for JSON.
		},
		clientID,
		clientSecret,
		options,
	)
	if err != nil {
		log.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	// Ingest records in a loop. IngestRecordOffset returns as soon as the record
	// is queued; the callback reports each acknowledgment as it arrives.
	log.Println("Ingesting records...")
	for i := 0; i < 100; i++ {
		// Change this string to match the schema of your table.
		jsonRecord := `{
            "device_name": "sensor-001",
            "temp": 20,
            "humidity": 60
        }`

		if _, err := stream.IngestRecordOffset(jsonRecord); err != nil {
			log.Printf("Failed to ingest record %d: %v", i, err)
		}
	}

	// Flush once: it returns after every queued record is acknowledged.
	if err := stream.Flush(); err != nil {
		log.Fatalf("Failed to flush stream: %v", err)
	}

	log.Printf("Acknowledged %d records, %d failed", tracker.acked.Load(), tracker.failed.Load())
}
