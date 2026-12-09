package main

import (
	"errors"
	"log"
	"os"
	"strings"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

// streamIDFileEnv names the file that stores the persistent stream ID. When the
// file exists, the example resumes that stream. Otherwise it creates a new one.
const streamIDFileEnv = "ZEROBUS_STREAM_ID_FILE"

func main() {
	// Get configuration from environment.
	serverEndpoint := os.Getenv("ZEROBUS_SERVER_ENDPOINT")
	workspaceURL := os.Getenv("DATABRICKS_WORKSPACE_URL")
	clientID := os.Getenv("DATABRICKS_CLIENT_ID")
	clientSecret := os.Getenv("DATABRICKS_CLIENT_SECRET")
	tableName := os.Getenv("ZEROBUS_TABLE_NAME")
	idFile := os.Getenv(streamIDFileEnv)
	if idFile == "" {
		idFile = "persistent-stream-id.txt"
	}

	if serverEndpoint == "" || workspaceURL == "" || clientID == "" || clientSecret == "" || tableName == "" {
		log.Fatal("Missing required environment variables")
	}

	sdk, err := zerobus.NewZerobusSdkWithOptions(
		serverEndpoint,
		workspaceURL,
		zerobus.WithApplicationName("my-app/1.0"),
	)
	if err != nil {
		log.Fatalf("Failed to create SDK: %v", err)
	}
	defer sdk.Free()

	options := zerobus.DefaultStreamConfigurationOptions()
	options.RecordType = zerobus.RecordTypeJson

	tableProps := zerobus.TableProperties{TableName: tableName}

	stream, err := openStream(sdk, tableProps, clientID, clientSecret, options, idFile)
	if err != nil {
		log.Fatalf("Failed to open persistent stream: %v", err)
	}
	defer stream.Close()

	// Each record gets one offset, so offset N is records[N]. A resumed stream
	// continues at the watermark plus one, so skip the records already committed.
	records := []string{
		`{"device_name": "sensor-001", "temp": 20, "humidity": 60}`,
		`{"device_name": "sensor-002", "temp": 21, "humidity": 61}`,
		`{"device_name": "sensor-003", "temp": 22, "humidity": 62}`,
		`{"device_name": "sensor-004", "temp": 23, "humidity": 63}`,
		`{"device_name": "sensor-005", "temp": 24, "humidity": 64}`,
	}
	start := 0
	if watermark, ok := stream.ResumeWatermark(); ok {
		start = int(watermark) + 1
		log.Printf("Resumed stream %s with watermark %d", stream.StreamID(), watermark)
	}

	// Ingest in a loop, then flush once.
	for _, record := range records[min(start, len(records)):] {
		if _, err := stream.IngestRecordOffset(record); err != nil {
			log.Fatalf("Failed to ingest record: %v", err)
		}
	}
	if err := stream.Flush(); err != nil {
		log.Fatalf("Failed to flush: %v", err)
	}
	log.Printf("Ingested %d records; all acknowledged", len(records)-min(start, len(records)))

	if err := stream.Close(); err != nil {
		log.Fatalf("Failed to close stream: %v", err)
	}
	log.Println("All operations completed successfully!")
}

// openStream resumes the stream whose ID is stored in idFile, or creates a new
// stream and stores its ID there. It stores the ID before any record is ingested,
// so the stream can be resumed after a crash.
func openStream(
	sdk *zerobus.ZerobusSdk,
	tableProps zerobus.TableProperties,
	clientID, clientSecret string,
	options *zerobus.StreamConfigurationOptions,
	idFile string,
) (*zerobus.ZerobusPersistentStream, error) {
	saved, err := os.ReadFile(idFile)
	if err == nil {
		id := strings.TrimSpace(string(saved))
		if id != "" {
			return sdk.ResumePersistentStream(tableProps, id, clientID, clientSecret, options)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}

	stream, err := sdk.CreatePersistentStream(tableProps, clientID, clientSecret, options)
	if err != nil {
		return nil, err
	}
	if err := os.WriteFile(idFile, []byte(stream.StreamID()), 0o600); err != nil {
		stream.Close()
		return nil, err
	}
	log.Printf("Created persistent stream %s (ID saved to %s)", stream.StreamID(), idFile)
	return stream, nil
}
