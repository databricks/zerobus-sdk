// Unary JSON ingestion example.
//
// Each IngestRecords call sends one batch and returns once it is durable. A
// unary client opens no stream, so it suits sparse traffic, such as a few
// batches per minute. Collect the records you have and send them in one call.
// For continuous ingestion, use a stream (see json/batch).
//
// Set these environment variables before running:
//
//	ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
//	DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
//
//	go run ./json/unary
//
// Target table:
//
//	orders(id INT, customer_name STRING, product_name STRING, quantity INT,
//	       price DOUBLE, status STRING, created_at TIMESTAMP, updated_at TIMESTAMP)
package main

import (
	"context"
	"log"

	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/examples/internal/exampleutil"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func main() {
	cfg := config.Load()

	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL,
		zerobus.WithApplicationName("json-unary"))
	if err != nil {
		log.Fatalf("create SDK: %v", err)
	}
	defer sdk.Close()

	// Create the client once and reuse it for every call to this table. This
	// sends nothing; the connection opens on the first call.
	client, err := sdk.NewUnaryClientWithAuth(cfg.TableName, zerobus.OAuth(cfg.ClientID, cfg.ClientSecret),
		zerobus.WithUnaryJSON())
	if err != nil {
		log.Fatalf("create unary client: %v", err)
	}

	now := exampleutil.NowMicros()
	batch := [][]byte{
		[]byte(exampleutil.MakeOrderJSON(1, "Alice Smith", "Wireless Mouse", 2, 25.99, "pending", now)),
		[]byte(exampleutil.MakeOrderJSON(2, "Bob Johnson", "Mechanical Keyboard", 1, 89.99, "shipped", now)),
		[]byte(exampleutil.MakeOrderJSON(3, "Carol Williams", "USB-C Hub", 3, 45.00, "delivered", now)),
	}

	// One call for the whole batch. It returns once all records are durable,
	// so there is nothing to flush or close afterwards.
	if _, err := client.IngestRecords(context.Background(), batch); err != nil {
		log.Fatalf("ingest batch: %v", err)
	}
	log.Printf("Batch of %d records is durable", len(batch))
}
