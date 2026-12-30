# Zerobus pure-Go SDK examples

Runnable examples for `github.com/databricks/zerobus-sdk/purego`.

## Available examples

| Example      | Format           | Pattern                          | Location       |
| ------------ | ---------------- | -------------------------------- | -------------- |
| JSON single  | JSON             | Single-record loop, then `Flush` | `json/single`  |
| JSON batch   | JSON             | One atomic batch                 | `json/batch`   |
| JSON PAT auth (Private Preview) | JSON | Simple: single-record loop, then `Flush` | `json/pat` |
| JSON federated auth | JSON | Single-record loop, then `Flush` | `json/federated` |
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
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>" # optional for json/pat
export ZEROBUS_TABLE_NAME="catalog.schema.orders"
export DATABRICKS_CLIENT_ID="<oauth-client-id>"
export DATABRICKS_CLIENT_SECRET="<oauth-client-secret>"
```

The `json/pat` example authenticates with a personal access token (Private
Preview; requires server-side enablement) instead of the client id and secret.
It uses the SDK's opt-in PAT API, so it builds only with the `zerobus_pat`
build tag (see [Running](#running)).
Create the token with the `zerobus` API scope in the workspace that the Zerobus
endpoint belongs to. The user or service principal that owns the token needs
the same Unity Catalog grants as the OAuth service principal: `USE CATALOG` and
`USE SCHEMA` on the table's catalog and schema, and `SELECT` and `MODIFY` on the
table. Then export it:

```bash
export DATABRICKS_TOKEN="<personal-access-token>"
```

The `json/federated` example authenticates with a token from an external
identity provider instead of the client secret. A federation policy must exist in
Databricks. Point `IDP_TOKEN_FILE` at a file that holds the current token; the
example reads it again for each token exchange:

```bash
export IDP_TOKEN_FILE="<path-to-idp-token>"
```

Set `DATABRICKS_SP_CLIENT_ID` to a service principal for workload identity
federation. Unset it for account-level federation.

## Running

From this directory:

```bash
go run ./json/single
go run ./json/batch
go run -tags zerobus_pat ./json/pat
go run ./json/unary
go run ./json/federated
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
