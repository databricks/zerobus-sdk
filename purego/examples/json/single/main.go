// Single-record JSON ingestion example.
//
// Queues records with IngestRecordOffset and calls Flush once at the end.
// If Flush fails, replays the unacknowledged records with RecreateStream.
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
	// run returns instead of exiting, so its deferred Close calls run.
	if err := run(config.Load()); err != nil {
		log.Fatal(err)
	}
	log.Println("All records acknowledged.")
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

	// 4. Flush once, then close. If the flush fails, close the stream and
	// replay its unacknowledged batches on a new stream. RecreateStream needs a
	// closed or failed stream. After a flush timeout, Close waits up to one more
	// flush timeout.
	if err := stream.Flush(); err != nil {
		log.Printf("flush failed: %v", err)
		_ = stream.Close() // reports the same failure
		retry, err := sdk.RecreateStream(context.Background(), stream)
		if err != nil {
			return fmt.Errorf("recreate stream: %w", err)
		}
		if err := retry.Flush(); err != nil {
			// sdk.Close tears retry down without another flush wait.
			return fmt.Errorf("flush replayed records: %w", err)
		}
		return retry.Close()
	}
	return stream.Close()
}
