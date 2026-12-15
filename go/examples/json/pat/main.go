//go:build zerobus_pat

// Simple example: JSON ingestion authenticated with a personal access token
// (Private Preview). Optimized for readability, not throughput.
//
// PAT authentication for Zerobus requires server-side enablement. The SDK's PAT
// API, and this example, build only with the zerobus_pat build tag:
//
//	go run -tags zerobus_pat .
//
// Create the PAT with the `zerobus` API scope in the workspace that the Zerobus
// endpoint belongs to. Arrow Flight streams do not support PAT authentication.
package main

import (
	"log"
	"os"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

func main() {
	// Get configuration from environment.
	serverEndpoint := os.Getenv("ZEROBUS_SERVER_ENDPOINT")
	// Optional for PAT authentication; OAuth and federation use this workspace URL.
	workspaceURL := os.Getenv("DATABRICKS_WORKSPACE_URL")
	token := os.Getenv("DATABRICKS_TOKEN")
	tableName := os.Getenv("ZEROBUS_TABLE_NAME")

	// Never log the token.
	if serverEndpoint == "" || token == "" || tableName == "" {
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

	// Configure stream options (optional).
	options := zerobus.DefaultStreamConfigurationOptions()
	options.RecordType = zerobus.RecordTypeJson

	// Create stream. The SDK sends the token as given and cannot refresh it:
	// once it expires or is revoked, creating or recovering the stream fails
	// with a non-retryable error.
	stream, err := sdk.CreateStreamWithPersonalAccessToken(
		zerobus.TableProperties{
			TableName:       tableName,
			DescriptorProto: nil, // Not needed for JSON.
		},
		token,
		options,
	)
	if err != nil {
		log.Fatalf("Failed to create stream: %v", err)
	}
	defer stream.Close()

	// Ingest records in a loop. IngestRecordOffset returns as soon as the record
	// is queued; the SDK sends it and tracks its acknowledgment in the background.
	log.Println("Ingesting records...")
	for i := 0; i < 5; i++ {
		// Change this string to match the schema of your table.
		jsonRecord := `{
            "device_name": "sensor-001",
            "temp": 20,
            "humidity": 60
        }`

		offset, err := stream.IngestRecordOffset(jsonRecord)
		if err != nil {
			log.Printf("Failed to ingest record %d: %v", i, err)
			// Check if error is retryable.
			if zerobusErr, ok := err.(*zerobus.ZerobusError); ok && zerobusErr.Retryable() {
				log.Printf("Error is retryable, could retry...")
			}
			continue
		}

		log.Printf("Ingested record %d at offset %d", i, offset)
	}

	// Wait once for every successfully queued record to be acknowledged.
	log.Println("Waiting for acknowledgments...")
	if err := stream.Flush(); err != nil {
		log.Fatalf("Failed to flush stream: %v", err)
	}

	if err := stream.Close(); err != nil {
		log.Fatalf("Failed to close stream: %v", err)
	}

	log.Println("All records successfully ingested and acknowledged!")
}
