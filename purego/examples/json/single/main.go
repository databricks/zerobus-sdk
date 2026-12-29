// Single-record JSON ingestion example.
//
// Queues records with IngestRecordOffset and calls Flush once at the end.
// If the flush fails, aborts the stream and replays the records that were not
// acknowledged on a fresh stream.
//
// Set these environment variables before running:
//
//	ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
//	DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
//
//	go run ./json/single
//
// Target table:
//
//	orders(id INT, customer_name STRING, product_name STRING, quantity INT,
//	       price DOUBLE, status STRING, created_at TIMESTAMP, updated_at TIMESTAMP)
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/examples/internal/exampleutil"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func openStream(sdk *zerobus.SDK, cfg config.Settings) (*zerobus.Stream, error) {
	return sdk.CreateStream(context.Background(), cfg.TableName,
		cfg.ClientID, cfg.ClientSecret, zerobus.WithJSON())
}

func main() {
	// run returns instead of exiting, so its deferred cleanup always runs.
	if err := run(config.Load()); err != nil {
		log.Fatal(err)
	}
}

func run(cfg config.Settings) error {
	// 1. Create SDK.
	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL,
		zerobus.WithProducerID("orders-writer"),
		zerobus.WithApplicationName("json-single"))
	if err != nil {
		return fmt.Errorf("create SDK: %w", err)
	}
	defer sdk.Close()

	// 2. Open JSON stream.
	stream, err := openStream(sdk, cfg)
	if err != nil {
		return fmt.Errorf("create stream: %w", err)
	}
	defer stream.Close()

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
			return fmt.Errorf("ingest record %d: %w", i+1, err)
		}
		log.Printf("Record %d queued with offset ID: %d", i+1, offset)
	}

	// 4. Flush once, then close. A failed flush leaves the stream active, so
	// abort it first: GetUnackedRecords works only on a stopped stream, and
	// Abort does not wait for another flush.
	if err := stream.Flush(); err != nil {
		log.Printf("flush failed: %v", err)
		_ = stream.Abort()
		unacked, err := stream.GetUnackedRecords()
		if err != nil {
			return fmt.Errorf("get unacknowledged records: %w", err)
		}
		return recoverUnacked(sdk, cfg, unacked)
	}
	if err := stream.Close(); err != nil {
		return fmt.Errorf("close: %w", err)
	}
	log.Println("All records acknowledged. Stream closed successfully.")
	return nil
}

// recoverUnacked re-ingests previously retrieved records on a new stream. A
// record that was not acknowledged may already be durable, so the replay is
// at-least-once.
func recoverUnacked(sdk *zerobus.SDK, cfg config.Settings, unacked [][]byte) error {
	if len(unacked) == 0 {
		return nil
	}
	log.Printf("Recovering %d unacknowledged records on a fresh stream.", len(unacked))
	retry, err := openStream(sdk, cfg)
	if err != nil {
		return fmt.Errorf("reopen stream: %w", err)
	}
	defer retry.Close()
	for _, rec := range unacked {
		if _, err := retry.IngestRecordOffset(rec); err != nil {
			return fmt.Errorf("re-ingest: %w", err)
		}
	}
	if err := retry.Flush(); err != nil {
		// Abort, so the deferred Close does not wait for acknowledgments again.
		_ = retry.Abort()
		return fmt.Errorf("re-flush: %w", err)
	}
	log.Println("Recovered records re-ingested and acknowledged.")
	return nil
}
