//go:build zerobus_pat

// Simple example: personal access token (PAT) authentication for a JSON
// stream. Optimized for readability, not throughput.
//
// Private Preview: PAT authentication for Zerobus requires server-side
// enablement. The SDK's PAT API, and this example, build only with the
// zerobus_pat build tag.
//
// Authenticates with a Databricks PAT instead of an OAuth client id and secret.
// Create the PAT with the zerobus API scope in the workspace that the Zerobus
// endpoint belongs to. The SDK sends it as given and never refreshes it, so the
// stream fails with a non-retryable error once the token expires or is revoked.
// Queues records with IngestRecordOffset and calls Flush once at the end.
//
// Set these environment variables before running:
//
//	ZEROBUS_SERVER_ENDPOINT, ZEROBUS_TABLE_NAME, DATABRICKS_TOKEN
//
// DATABRICKS_WORKSPACE_URL is optional: PAT authentication does not use it.
//
//	go run -tags zerobus_pat ./json/pat
//
// Target table:
//
//	orders(id INT, customer_name STRING, product_name STRING, quantity INT,
//	       price DOUBLE, status STRING, created_at TIMESTAMP, updated_at TIMESTAMP)
package main

import (
	"context"
	"errors"
	"log"

	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/examples/internal/exampleutil"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func main() {
	cfg := config.LoadPAT()

	// 1. Create SDK. PAT authentication does not use the workspace URL.
	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL,
		zerobus.WithApplicationName("json-pat"))
	if err != nil {
		log.Fatalf("create SDK: %v", err)
	}
	defer sdk.Close()

	// 2. Open a JSON stream authenticated with the PAT. WithWaitForReady
	// surfaces a rejected token here instead of on Flush.
	stream, err := sdk.CreateStreamWithPersonalAccessToken(context.Background(),
		cfg.TableName, cfg.Token, zerobus.WithJSON(), zerobus.WithWaitForReady())
	if err != nil {
		// A rejected token is not retryable: replace the token before trying again.
		log.Fatalf("create stream (retryable=%t): %v", zerobus.Retryable(err), err)
	}

	now := exampleutil.NowMicros()

	// 3. Queue records without per-record waits.
	records := []string{
		exampleutil.MakeOrderJSON(1, "Alice Smith", "Wireless Mouse", 2, 25.99, "pending", now),
		exampleutil.MakeOrderJSON(2, "Bob Johnson", "Mechanical Keyboard", 1, 89.99, "shipped", now),
		exampleutil.MakeOrderJSON(3, "Carol Williams", "USB-C Hub", 3, 45.00, "delivered", now),
	}
	for i, rec := range records {
		offset, err := stream.IngestRecordOffset([]byte(rec))
		if err != nil {
			if errors.Is(err, zerobus.ErrPayloadTooLarge) {
				log.Fatalf("record %d exceeds the stream limit: %v", i+1, err)
			}
			log.Fatalf("ingest record %d: %v", i+1, err)
		}
		log.Printf("Record %d queued with offset ID: %d", i+1, offset)
	}

	// 4. Flush once, then close. See json/single for replaying unacknowledged
	// records after a failed flush.
	if err := stream.Flush(); err != nil {
		log.Fatalf("flush failed: %v", err)
	}
	if err := stream.Close(); err != nil {
		log.Fatalf("close: %v", err)
	}
	log.Println("All records acknowledged. Stream closed successfully.")
}
