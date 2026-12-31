// Single-record protobuf ingestion example.
//
// Queues records with IngestRecordOffsetContext and calls FlushContext once.
// Uses a descriptor marshaled from generated bindings.
//
// Set these environment variables before running:
//
//	ZEROBUS_SERVER_ENDPOINT, DATABRICKS_WORKSPACE_URL, ZEROBUS_TABLE_NAME,
//	DATABRICKS_CLIENT_ID, DATABRICKS_CLIENT_SECRET
//
//	go run ./proto/single
//
// Target table:
//
//	orders(id INT, customer_name STRING, product_name STRING, quantity INT,
//	       price DOUBLE, status STRING, created_at TIMESTAMP, updated_at TIMESTAMP)
package main

import (
	"context"
	"log"

	"google.golang.org/protobuf/proto"

	"github.com/databricks/zerobus-sdk/purego/examples/config"
	"github.com/databricks/zerobus-sdk/purego/examples/internal/exampleutil"
	"github.com/databricks/zerobus-sdk/purego/examples/proto/pb"
	"github.com/databricks/zerobus-sdk/purego/zerobus"
)

// makeOrder builds one Order message matching the table columns.
func makeOrder(id int, customer, product string, quantity int, price float64, status string, ts int64) *pb.Order {
	return &pb.Order{
		Id:           proto.Int32(int32(id)),
		CustomerName: proto.String(customer),
		ProductName:  proto.String(product),
		Quantity:     proto.Int32(int32(quantity)),
		Price:        proto.Float64(price),
		Status:       proto.String(status),
		CreatedAt:    proto.Int64(ts),
		UpdatedAt:    proto.Int64(ts),
	}
}

func main() {
	ctx := context.Background()
	cfg := config.Load()

	// Descriptor for the proto stream.
	descriptor, err := config.MessageDescriptorBytes((&pb.Order{}).ProtoReflect().Descriptor())
	if err != nil {
		log.Fatalf("marshal descriptor: %v", err)
	}

	sdk, err := zerobus.New(cfg.ServerEndpoint, cfg.WorkspaceURL,
		zerobus.WithApplicationName("proto-single"))
	if err != nil {
		log.Fatalf("create SDK: %v", err)
	}
	defer sdk.Close()

	stream, err := sdk.CreateStream(context.Background(), cfg.TableName,
		cfg.ClientID, cfg.ClientSecret, zerobus.WithProto(descriptor))
	if err != nil {
		log.Fatalf("create stream: %v", err)
	}
	defer stream.CloseContext(ctx)

	now := exampleutil.NowMicros()

	// Queue records one at a time without per-record waits.
	orders := []*pb.Order{
		makeOrder(1, "Alice Smith", "Wireless Mouse", 2, 25.99, "pending", now),
		makeOrder(2, "Bob Johnson", "Mechanical Keyboard", 1, 89.99, "shipped", now),
		makeOrder(3, "Carol Williams", "USB-C Hub", 3, 45.00, "delivered", now),
	}
	for i, order := range orders {
		data, err := proto.Marshal(order)
		if err != nil {
			log.Fatalf("marshal record %d: %v", i+1, err)
		}
		offset, err := stream.IngestRecordOffsetContext(ctx, zerobus.ProtoRecord(data))
		if err != nil {
			log.Fatalf("ingest record %d: %v", i+1, err)
		}
		log.Printf("Record %d queued with offset ID: %d", i+1, offset)
	}

	// Flush once at the end.
	if err := stream.FlushContext(ctx); err != nil {
		log.Fatalf("flush: %v", err)
	}
	log.Println("All records acknowledged.")
	if err := stream.CloseContext(ctx); err != nil {
		log.Fatalf("close: %v", err)
	}
	log.Println("Stream closed successfully.")
}
