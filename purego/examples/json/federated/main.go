// Federated authentication JSON ingestion example.
//
// Exchanges an identity provider token for a Databricks token, queues records
// with IngestRecordOffset and calls Flush once at the end.
//
// Set these environment variables before running:
//
//	ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
//	IDP_TOKEN_FILE, and, for workload identity federation,
//	DATABRICKS_SP_CLIENT_ID
//
//	go run ./json/federated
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
	"os"
	"strings"

	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/examples/internal/exampleutil"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func main() {
	cfg := config.LoadFederated()

	// The SDK calls this only when it must exchange a token. Reading the file
	// each time picks up a rotated token. A missing or unreadable file is a
	// permanent failure, so the SDK does not retry it.
	idpToken := func(ctx context.Context) (string, error) {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		b, err := os.ReadFile(cfg.TokenFile)
		if err != nil {
			return "", permanentError{fmt.Errorf("read IDP_TOKEN_FILE: %w", err)}
		}
		return strings.TrimSpace(string(b)), nil
	}
	var opts []zerobus.FederatedOption
	if cfg.ClientID != "" {
		opts = append(opts, zerobus.WithClientID(cfg.ClientID))
	}

	// 1. Create SDK.
	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL,
		zerobus.WithApplicationName("json-federated"))
	if err != nil {
		log.Fatalf("create SDK: %v", err)
	}
	defer sdk.Close()

	// 2. Open JSON stream.
	stream, err := sdk.CreateStreamWithAuth(context.Background(), cfg.TableName,
		zerobus.Federated(idpToken, opts...), zerobus.WithJSON())
	if err != nil {
		log.Fatalf("create stream: %v", err)
	}

	// 3. Queue records without per-record waits.
	now := exampleutil.NowMicros()
	records := []string{
		exampleutil.MakeOrderJSON(1, "Alice Smith", "Wireless Mouse", 2, 25.99, "pending", now),
		exampleutil.MakeOrderJSON(2, "Bob Johnson", "Mechanical Keyboard", 1, 89.99, "shipped", now),
		exampleutil.MakeOrderJSON(3, "Carol Williams", "USB-C Hub", 3, 45.00, "delivered", now),
	}
	for i, rec := range records {
		if _, err := stream.IngestRecordOffset([]byte(rec)); err != nil {
			log.Fatalf("ingest record %d: %v", i+1, err)
		}
	}

	// 4. Flush once, then close. See json/single for how to replay
	// unacknowledged records after a failure.
	if err := stream.Flush(); err != nil {
		log.Fatalf("flush: %v", err)
	}
	if err := stream.Close(); err != nil {
		log.Fatalf("close: %v", err)
	}
	log.Println("All records acknowledged. Stream closed successfully.")
}

// permanentError is a failure that retrying cannot fix. The SDK reads
// IsRetryable to decide whether to call the supplier again.
type permanentError struct{ err error }

func (e permanentError) Error() string   { return e.err.Error() }
func (e permanentError) Unwrap() error   { return e.err }
func (permanentError) IsRetryable() bool { return false }
