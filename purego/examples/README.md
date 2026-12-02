# Zerobus pure-Go SDK examples

Runnable examples for `github.com/databricks/zerobus-sdk/purego`.

## Available examples

| Example      | Format           | Pattern                          | Location       |
| ------------ | ---------------- | -------------------------------- | -------------- |
| JSON single  | JSON             | Single-record loop, then `Flush` | `json/single`  |
| JSON batch   | JSON             | One atomic batch                 | `json/batch`   |
| JSON unary   | JSON             | One batch per call, no stream (sparse traffic) | `json/unary` |
| Proto single | Protocol Buffers | Single-record loop, then `Flush` | `proto/single` |
| Proto batch  | Protocol Buffers | One atomic batch                 | `proto/batch`  |
| Proto runtime | Runtime Protocol Buffers | Descriptor and messages built in Go | `proto/runtime` |
| UC proto JSON single | Protocol Buffers (UC descriptor) | JSON loop, then `Flush` | `dynamic/single` |
| UC proto JSON batch | Protocol Buffers (UC descriptor) | One JSON batch | `dynamic/batch` |
| UC proto messages | Protocol Buffers (UC descriptor) | Runtime messages, then `Flush` | `dynamic/proto` |

Every stream example uses **loop-then-`Flush()`**: queue records, then flush
once. The unary example sends one batch in one `IngestRecords` call, which
returns once the batch is durable, so it has nothing to flush.

## Prerequisites

### 1. Create a Delta table

```sql
CREATE TABLE catalog.schema.orders (
  id INT,
  customer_name STRING,
  product_name STRING,
  quantity INT,
  price DOUBLE,
  status STRING,
  created_at TIMESTAMP,
  updated_at TIMESTAMP
);
```

### 2. Set up a service principal

Create a service principal with `SELECT` and `MODIFY` on the table and an OAuth client id/secret.

### 3. Configure connection info

Export these before running. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the endpoint and workspace URL formats on each cloud:

```bash
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="catalog.schema.orders"
export DATABRICKS_CLIENT_ID="<oauth-client-id>"
export DATABRICKS_CLIENT_SECRET="<oauth-client-secret>"
```

## Running

From this directory:

```bash
go run ./json/single
go run ./json/batch
go run ./json/unary
go run ./proto/single
go run ./proto/batch
go run ./proto/runtime
go run ./dynamic/single
go run ./dynamic/batch
go run ./dynamic/proto
```

## Regenerating the proto bindings

The proto single and batch examples use bindings generated from
`proto/orders.proto` into `proto/pb/`. Regenerate after schema edits (`protoc`
and `protoc-gen-go` required):

```bash
cd proto && ./generate_proto.sh
```

`orders.proto` mirrors the table schema. Keep them in sync.

The proto runtime example builds its descriptor and messages directly in Go. It
does not use `.proto` files or generated bindings.
