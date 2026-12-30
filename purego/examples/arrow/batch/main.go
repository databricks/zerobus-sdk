//go:build zerobus_arrow

// Arrow ingestion example. Run from examples/ with:
//
//	go run -tags zerobus_arrow ./arrow/batch
//
// Set ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
// DATABRICKS_CLIENT_ID and DATABRICKS_CLIENT_SECRET. The table must have one
// BIGINT column named id.
package main

import (
	"context"
	"log"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

func run() error {
	cfg := config.Load()
	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL)
	if err != nil {
		return err
	}
	defer sdk.Close()
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	stream, err := sdk.CreateArrowStream(context.Background(), cfg.TableName, cfg.ClientID, cfg.ClientSecret, schema, nil)
	if err != nil {
		return err
	}
	defer stream.Close()
	builder := array.NewInt64Builder(memory.DefaultAllocator)
	defer builder.Release()
	for i := int64(0); i < 3; i++ {
		builder.AppendValues([]int64{i * 2, i*2 + 1}, nil)
		col := builder.NewArray()
		batch := array.NewRecordBatch(schema, []arrow.Array{col}, 2)
		col.Release()
		_, err := stream.IngestBatchOffset(batch)
		batch.Release()
		if err != nil {
			return err
		}
	}
	if err := stream.Flush(); err != nil {
		return err
	}
	return stream.Close()
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}
