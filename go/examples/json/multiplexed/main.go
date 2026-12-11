package main

import (
	"errors"
	"fmt"
	"log"
	"os"

	zerobus "github.com/databricks/zerobus-sdk/go"
)

func run() (result error) {
	// Get configuration from environment.
	endpoint := os.Getenv("ZEROBUS_SERVER_ENDPOINT")
	workspace := os.Getenv("DATABRICKS_WORKSPACE_URL")
	table := os.Getenv("ZEROBUS_TABLE_NAME")
	clientID := os.Getenv("DATABRICKS_CLIENT_ID")
	secret := os.Getenv("DATABRICKS_CLIENT_SECRET")
	if endpoint == "" || workspace == "" || table == "" || clientID == "" || secret == "" {
		return errors.New("missing required environment variables")
	}

	// WithApplicationName is optional. It appends an application identifier to
	// the Go SDK user-agent sent to Zerobus.
	sdk, err := zerobus.NewZerobusSdkWithOptions(endpoint, workspace, zerobus.WithApplicationName("multiplexed-example/1.0"))
	if err != nil {
		return err
	}
	defer sdk.Free()

	// Configure stream options (optional).
	opts := zerobus.DefaultStreamConfigurationOptions()
	opts.RecordType = zerobus.RecordTypeJson

	// Open 4 sub-streams to the same table. IngestRecord spreads records
	// round-robin across them.
	stream, err := sdk.CreateMultiplexedStream(zerobus.TableProperties{TableName: table}, zerobus.OAuth(clientID, secret), 4, &zerobus.MultiplexedStreamOptions{Options: opts})
	if err != nil {
		return err
	}
	defer func() {
		if err := stream.Close(); err != nil {
			// A failed Close keeps the stream for recovery. Log how many
			// records were not acknowledged, then free the stream with a
			// second Close.
			records, uerr := stream.GetUnackedRecords()
			if uerr != nil {
				log.Printf("Failed to get unacknowledged records: %v", uerr)
			} else {
				log.Printf("%d records were not acknowledged", len(records))
			}
			result = errors.Join(result, err, stream.Close())
		}
	}()

	// Ingest records in a loop. IngestRecord returns once the record is queued;
	// the SDK sends it and tracks its acknowledgment in the background.
	for i := 0; i < 10; i++ {
		// Change this string to match the schema of your table.
		record := fmt.Sprintf(`{"device_name":"sensor-%03d","temp":20,"humidity":60}`, i)
		if _, err := stream.IngestRecord(record); err != nil {
			return err
		}
	}

	// Wait once for every queued record to be acknowledged.
	return stream.Flush()
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
