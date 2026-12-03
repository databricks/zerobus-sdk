// Unary live tests run only when all five variables are set:
// ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
// DATABRICKS_CLIENT_ID, and DATABRICKS_CLIENT_SECRET. Otherwise they are
// skipped. Run them from purego/ with:
//
//	go test -count=1 -v -run Live ./zerobus/
//
// A successful live run shows four PASS results and no SKIP results. The table
// must have this schema:
//
//	id INT, customer_name STRING, product_name STRING, quantity INT,
//	price DOUBLE, status STRING, created_at TIMESTAMP, updated_at TIMESTAMP
//
// One full run inserts 12 rows and deletes none: 11 in Batches and 1 in
// SingleRecord, all with customer_name values starting purego-unary-. The
// schema-mismatch record in SchemaMismatch is rejected and not inserted. Use a
// test table, since the rows stay.
//
// The service principal needs USE CATALOG, USE SCHEMA, MODIFY, and SELECT.

package zerobus_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

type unaryLiveConfig struct {
	endpoint, workspace, table, clientID, secret string
}

func liveConfig(t *testing.T) unaryLiveConfig {
	t.Helper()
	cfg := unaryLiveConfig{
		endpoint:  os.Getenv("ZEROBUS_SERVER_ENDPOINT"),
		workspace: os.Getenv("DATABRICKS_WORKSPACE_URL"),
		table:     os.Getenv("ZEROBUS_TABLE_NAME"),
		clientID:  os.Getenv("DATABRICKS_CLIENT_ID"),
		secret:    os.Getenv("DATABRICKS_CLIENT_SECRET"),
	}
	if cfg.endpoint == "" || cfg.workspace == "" || cfg.table == "" || cfg.clientID == "" || cfg.secret == "" {
		t.Skip("set ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME, DATABRICKS_CLIENT_ID, and DATABRICKS_CLIENT_SECRET")
	}
	return cfg
}

func orderJSON(tag string, i int) []byte {
	ts := time.Now().UnixMicro()
	return []byte(fmt.Sprintf(
		`{"id":%d,"customer_name":%q,"product_name":"product","quantity":1,"price":1.5,"status":"new","created_at":%d,"updated_at":%d}`,
		i, fmt.Sprintf("purego-unary-%s-%d", tag, i), ts, ts))
}

func liveUnaryClient(t *testing.T, cfg unaryLiveConfig) *zerobus.UnaryClient {
	t.Helper()
	sdk, err := zerobus.New(cfg.endpoint, cfg.workspace)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sdk.Close() })
	client, err := sdk.NewUnaryClient(cfg.table, cfg.clientID, cfg.secret, zerobus.WithUnaryJSON())
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func liveContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestUnaryClientLiveBatches(t *testing.T) {
	client := liveUnaryClient(t, liveConfig(t))
	ctx := liveContext(t)
	batch := make([][]byte, 10)
	for i := range batch {
		batch[i] = orderJSON("batch", i)
	}
	for _, records := range [][][]byte{{orderJSON("single-batch", 0)}, batch} {
		if result, err := client.IngestRecords(ctx, records); err != nil || result == nil {
			t.Fatalf("IngestRecords = (%v, %v), want a non-nil result", result, err)
		}
	}
}

func TestUnaryClientLiveSingleRecord(t *testing.T) {
	client := liveUnaryClient(t, liveConfig(t))
	if result, err := client.IngestRecord(liveContext(t), orderJSON("single", 0)); err != nil || result == nil {
		t.Fatalf("IngestRecord = (%v, %v), want a non-nil result", result, err)
	}
}

func TestUnaryClientLiveSchemaMismatch(t *testing.T) {
	client := liveUnaryClient(t, liveConfig(t))
	record := strings.Replace(string(orderJSON("invalid", 0)), `"quantity":1`, `"quantity":"not a number"`, 1)
	_, err := client.IngestRecords(liveContext(t), [][]byte{[]byte(record)})
	if err == nil || zerobus.Retryable(err) || status.Code(err) != codes.InvalidArgument {
		t.Fatalf("got %v, want terminal InvalidArgument", err)
	}
}

func TestUnaryClientLiveWrongSecret(t *testing.T) {
	cfg := liveConfig(t)
	cfg.secret = "not-the-secret"
	client := liveUnaryClient(t, cfg)
	_, err := client.IngestRecords(liveContext(t), [][]byte{orderJSON("wrong-secret", 0)})
	if err == nil || zerobus.Retryable(err) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want a terminal token error, not the caller deadline", err)
	}
	if _, ok := status.FromError(err); ok {
		t.Fatalf("got gRPC status in token error: %v", err)
	}
}
