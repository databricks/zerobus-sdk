# Zerobus Go SDK

A high-performance Go client for streaming data ingestion into Databricks Delta tables using the Zerobus service.

## Disclaimer

[Public Preview](https://docs.databricks.com/release-notes/release-types.html): This SDK is supported for production use cases and is available to all customers. Databricks is actively working on stabilizing the Zerobus Ingest SDK for Go. Minor version updates may include backwards-incompatible changes.

We are keen to hear feedback from you on this SDK. Please [file issues](https://github.com/databricks/zerobus-sdk/issues), and we will address them.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Getting Started](#getting-started)
  - [Installation](#installation)
  - [Development Setup](#development-setup)
- [Quick Start](#quick-start)
- [Repository Structure](#repository-structure)
- [How It Works](#how-it-works)
  - [Architecture Overview](#architecture-overview)
  - [Data Flow](#data-flow)
  - [Authentication Flow](#authentication-flow)
  - [Personal Access Token Authentication (Private Preview)](#personal-access-token-authentication-private-preview)
  - [Custom Authentication](#custom-authentication)
  - [External-IdP Federation (e.g. Entra ID)](#external-idp-federation-eg-entra-id)
- [Persistent Streams (Beta)](#persistent-streams-beta)
  - [Create, save the stream ID, and resume](#create-save-the-stream-id-and-resume)
- [Usage Guide](#usage-guide)
  - [1. Initialize the SDK](#1-initialize-the-sdk)
  - [2. Configure Authentication](#2-configure-authentication)
  - [3. Create a Stream](#3-create-a-stream)
  - [4. Ingest Data](#4-ingest-data)
  - [5. Handle Acknowledgments](#5-handle-acknowledgments)
  - [6. Error Handling](#6-error-handling)
  - [7. Close the Stream](#7-close-the-stream)
- [Configuration Options](#configuration-options)
- [Error Handling](#error-handling)
- [Examples](#examples)
- [Arrow Flight Ingestion](#arrow-flight-ingestion)
- [Tests](#tests)
- [Best Practices](#best-practices)
- [Migration Guide](#migration-guide)
- [API Reference](#api-reference)
- [Building from Source](#building-from-source)
- [Community and Contributing](#community-and-contributing)
- [License](#license)
- [Requirements](#requirements)

## Overview

The Zerobus Go SDK provides a robust, CGO-based wrapper around the high-performance Rust implementation for ingesting large volumes of data into Databricks Delta tables. It abstracts the complexity of the Zerobus service and handles authentication, retries, stream recovery, and acknowledgment tracking automatically.

**What is Zerobus?** Zerobus is a high-throughput streaming service for direct data ingestion into Databricks Delta tables, optimized for real-time data pipelines and high-volume workloads.

This SDK wraps the [Rust SDK](https://github.com/databricks/zerobus-sdk/tree/main/rust) using CGO and FFI (Foreign Function Interface), providing an idiomatic Go API while leveraging the performance and reliability of the underlying Rust implementation.

## Features

- **Static Linking** - Self-contained binaries with no runtime dependencies or LD_LIBRARY_PATH configuration
- **High-throughput streaming ingestion** into Databricks Delta tables
- **Automatic OAuth 2.0 authentication** with Unity Catalog
- **External-IdP federation** - Authenticate with a Microsoft Entra ID (or other OIDC) token instead of a Databricks OAuth secret
- **Simple JSON ingestion** - No code generation required for basic use cases
- **Protocol Buffers support** for type-safe, efficient data encoding
- **Batch ingestion** - Ingest multiple records at once for maximum throughput
- **Backpressure control** to manage memory usage
- **Automatic retry and recovery** for transient failures
- **Configurable timeouts and retry policies**
- **Immediate offset returns** for ingested records
- **Graceful stream management** - Proper flushing and resource cleanup
- **Arrow Flight ingestion** - High-throughput Apache Arrow RecordBatch ingestion via the Arrow Flight protocol

## Getting Started

Choose your installation path:

| Path | When to Use |
|------|-------------|
| **[Standard Installation](#installation)** | You want to use the SDK in your project (via `go get`) |
| **[Development Setup](#development-setup)** | You want to contribute or build from source (via `git clone`) |

### Installation

The Zerobus Go SDK is a CGO-based wrapper around a high-performance Rust core. For the best experience, use a tagged release which includes pre-built binaries.

**Prerequisites:**

Before using the SDK, you need a Databricks workspace URL, a Delta table, and a service principal (or a PAT with the `zerobus` scope for the PAT example). See the [monorepo prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/README.md#prerequisites) for detailed setup instructions.

- **Go 1.21+**
- **CGO enabled** (enabled by default)
- **C compiler** (gcc or clang)

**Installation Steps:**

```bash
# Add the SDK to your project (use a tagged version for pre-built binaries)
go get github.com/databricks/zerobus-sdk/go@latest
```

> Tagged releases and checkouts that include `go/lib/` archives (including `@main` and commit hashes) do not need Rust or `go generate`. Rebuild the FFI only when you change `rust/ffi` or the archive for your platform is missing. Builds with the opt-in `zerobus_pat` tag have an extra archive requirement; see [Personal Access Token Authentication](#personal-access-token-authentication-private-preview).

**In your code:**

In these snippets, `serverEndpoint` is your Zerobus server endpoint and `workspaceURL` is your
workspace URL. See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for the format on each cloud.

```go
import zerobus "github.com/databricks/zerobus-sdk/go"

func main() {
    sdk, err := zerobus.NewZerobusSdk(
        serverEndpoint,
        workspaceURL,
    )
    if err != nil {
        log.Fatal(err)
    }
    defer sdk.Free()
    // ... create streams and ingest data
}
```

> After `go get` of a tagged release, `go build` works normally. The pre-built Rust library is statically linked into your binary.

### Development Setup

**Prerequisites:**
- Same as above (Go, CGO, Rust, C compiler, Databricks workspace)
- **Git**

**Setup:**

```bash
# Clone the repository
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/go
# Archives under lib/ are committed. Rebuild the FFI only if you change rust/ffi:
# go generate
make build
```

See [Building from Source](#building-from-source) for more build options and [Community and Contributing](#community-and-contributing) for contribution guidelines.

## Quick Start

JSON and Protocol Buffers share one stream API, with two ingestion methods. Arrow Flight is a separate columnar API.

**Serialization:**
- **JSON** (Recommended for getting started): Simpler approach using JSON strings, no schema generation required
- **Protocol Buffers** (Recommended for production): Type-safe approach with schema validation at compile time

**Ingestion Methods:**
- **Single-record** (`IngestRecordOffset`): Queue records one at a time. The returned offset is an admission handle, not a durability confirmation. Call `Flush()` once to wait for server acknowledgments.
- **Batch** (`IngestRecordsOffset`): Ingest multiple records at once with all-or-nothing semantics for higher throughput

See [`examples/README.md`](examples/README.md) for detailed setup instructions and examples for all combinations.

### JSON Ingestion (Simplest Approach)

Perfect for getting started quickly without code generation:

```go
package main

import (
    "log"
    "os"
    zerobus "github.com/databricks/zerobus-sdk/go"
)

func main() {
    // 1. Initialize SDK
    sdk, err := zerobus.NewZerobusSdk(
        os.Getenv("ZEROBUS_SERVER_ENDPOINT"),
        os.Getenv("DATABRICKS_WORKSPACE_URL"),
    )
    if err != nil {
        log.Fatal(err)
    }
    defer sdk.Free()

    // 2. Configure for JSON records
    options := zerobus.DefaultStreamConfigurationOptions()
    options.RecordType = zerobus.RecordTypeJson

    // 3. Create stream
    stream, err := sdk.CreateStream(
        zerobus.TableProperties{
            TableName: "catalog.schema.table",
        },
        "your-client-id",
        "your-client-secret",
        options,
    )
    if err != nil {
        log.Fatal(err)
    }
    defer stream.Close()

    // 4. Queue records without waiting for each acknowledgment.
    records := []string{
        `{"id": 1, "message": "Hello"}`,
        `{"id": 2, "message": "World"}`,
    }
    for _, record := range records {
        if _, err := stream.IngestRecordOffset(record); err != nil {
            log.Fatal(err)
        }
    }

    // 5. Wait once for every queued record to be acknowledged.
    if err := stream.Flush(); err != nil {
        log.Fatal(err)
    }
    log.Println("Records confirmed by server")
}
```

### Protocol Buffer Ingestion (Production Recommended)

For type-safe, efficient ingestion in production:

```go
import (
    "google.golang.org/protobuf/proto"
    "google.golang.org/protobuf/types/descriptorpb"
)

// 1. Load descriptor from generated files
descriptorBytes, err := os.ReadFile("path/to/schema.descriptor")
if err != nil {
    log.Fatal(err)
}

// 2. Create stream for Proto records
options := zerobus.DefaultStreamConfigurationOptions()
options.RecordType = zerobus.RecordTypeProto

stream, err := sdk.CreateStream(
    zerobus.TableProperties{
        TableName:       "catalog.schema.table",
        DescriptorProto: descriptorBytes,
    },
    clientID,
    clientSecret,
    options,
)

// 3. Send proto-encoded record to server
// Returns an offset that identifies this record in the ingestion sequence
offset, err := stream.IngestRecordOffset(protoBytes)
if err != nil {
    log.Fatal(err)
}
log.Printf("Record queued with offset %d", offset)

// 4. Optionally wait for server acknowledgment of this specific record.
// For bulk ingestion, ingest in a loop and call stream.Flush() once instead —
// see the "Idiomatic high-throughput flow" under Usage Guide → Ingest Data.
if err := stream.WaitForOffset(offset); err != nil {
    log.Fatal(err)
}
log.Println("Record confirmed by server")
```

### Protocol Buffers Without a `.proto` File

`ProtoSchema` builds the descriptor from the table's Unity Catalog metadata and
encodes JSON records into it. Pass it the body of
`GET /api/2.1/unity-catalog/tables/{full_name}`; the SDK does not fetch it.

```go
schema, err := zerobus.NewProtoSchemaFromUCJSON(tableJSON)
if err != nil {
    log.Fatal(err)
}
defer schema.Free()

stream, err := sdk.CreateStream(
    zerobus.TableProperties{
        TableName:       "catalog.schema.table",
        DescriptorProto: schema.DescriptorProto(),
    },
    clientID,
    clientSecret,
    zerobus.DefaultStreamConfigurationOptions(), // RecordTypeProto
)
if err != nil {
    log.Fatal(err)
}
defer stream.Close()

// rows holds one JSON record per row, such as
// `{"id": 1, "created_at": 1700000000000000}`.
for _, row := range rows {
    record, err := schema.EncodeJSON(row)
    if err != nil {
        log.Fatal(err)
    }
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

It works the same way with a persistent stream. `EncodeJSON` expects these
JSON forms:

| Column type | JSON value |
|-------------|------------|
| `DATE` | integer days since the Unix epoch |
| `TIMESTAMP`, `TIMESTAMP_NTZ` | integer microseconds since the Unix epoch |
| `DECIMAL` | string, such as `"123.45"` |
| `BINARY` | base64 string |
| `VARIANT` | string that holds the variant's JSON |
| `BIGINT` above 2^53 | string, to keep its precision |
| `ARRAY`, `MAP`, `STRUCT` | array, object, object |

Keys that are not columns are ignored. A record that omits a non-nullable
scalar or `STRUCT` column fails to encode. A row with every column null encodes
to zero bytes, which the ingest calls accept as a record.

The descriptor is a proto2 message whose nullable fields also set
`proto3_optional`, and `protodesc.NewFile` rejects that combination. To build a
`protoreflect` descriptor from `DescriptorProto()`, for example for `dynamicpb`,
first clear `Proto3Optional` on every field, nested messages included. The flag
does not change the wire format.

A `MAP` inside a `STRUCT` needs one more step. Its map entry message is named
after the struct path, such as `AddressTagsEntry` for the field `tags` of the
column `address`, and `protodesc.NewFile` accepts only the field name plus
`Entry`, here `TagsEntry`. Rename the entry message, and set the field's type
name to the new name. A top-level `MAP` column needs no rename.

### Next Steps

- See [Usage Guide](#usage-guide) for detailed step-by-step documentation
- See [Examples](#examples) for complete working examples you can run
- See [Configuration Options](#configuration-options) to tune performance

## Repository Structure

```
go/
├── zerobus.go                      # Main SDK and stream implementation
├── ffi.go                          # CGO bindings to Rust FFI
├── ffi_test.go                     # CGO bindings tests
├── errors.go                       # Error types
├── types.go                        # Type definitions
├── ack.go                          # Acknowledgment handling
├── build.go                        # Build utilities and go:generate
├── build_rust.sh                   # Rust build script
├── go.mod                          # Go module definition
│
├── examples/                       # Working examples
│   ├── json/                       # JSON ingestion examples
│   │   ├── single/                 # Single record ingestion
│   │   │   ├── main.go
│   │   │   └── go.mod
│   │   ├── batch/                  # Batch ingestion
│   │   │   ├── main.go
│   │   │   └── go.mod
│   │   └── pat/                    # Personal access token auth (Private Preview)
│   │       ├── main.go
│   │       └── go.mod
│   └── proto/                      # Protocol Buffer examples
│       ├── single/                 # Single record ingestion
│       │   ├── main.go
│       │   └── go.mod
│       ├── batch/                  # Batch ingestion
│       │   ├── main.go
│       │   └── go.mod
│       ├── air_quality.proto       # Example proto schema
│       ├── pb/                     # Generated proto code
│       └── go.mod                  # Shared proto module
│
├── Makefile                        # Build automation
├── README.md                       # This file
├── CHANGELOG.md                    # Version history
├── CONTRIBUTING.md                 # Contribution guidelines
└── NOTICE                          # Third-party attribution
```

### Key Components

- **Root directory** - The main Go SDK library
- **`lib/`** - Pre-built static FFI libraries for supported platforms
- **`examples/`** - Complete working examples demonstrating SDK usage
- **`Makefile`** - Standard make targets for building, testing, and linting

## How It Works

### Architecture Overview

```
┌─────────────────┐
│   Go SDK        │  ← Idiomatic Go API (this package)
│   (zerobus)     │
└────────┬────────┘
         │ CGO (Static Linking)
┌────────▼────────┐
│  Rust FFI Crate │  ← C-compatible wrapper
│ (zerobus-ffi)   │
└────────┬────────┘
         │
┌────────▼────────┐
│  Rust SDK       │  ← Core async implementation (Tokio)
│  (rust/)        │     - gRPC bidirectional streaming
└────────┬────────┘     - OAuth 2.0 authentication
         │              - Automatic recovery
         ▼
   Databricks
 Zerobus Service
```

The Go SDK consists of three layers:

1. **Go SDK Layer** - Provides idiomatic Go APIs, manages object lifecycles, and handles Go-specific error handling
2. **FFI Layer** - C-compatible interface that bridges Go and Rust, handling memory management across the boundary
3. **Rust Core** - High-performance async implementation with gRPC streaming, OAuth, and automatic recovery

### Data Flow

1. **Ingestion** - Your app calls `stream.IngestRecordOffset(data)` or `stream.IngestRecordsOffset(batch)`
2. **Buffering** - Records are placed in the landing zone with logical offsets
3. **Sending** - Sender task sends records over gRPC with physical offsets
4. **Acknowledgment** - Receiver task gets server ack and resolves the offset
5. **Recovery** - If connection fails, supervisor reconnects and resends unacked records

### Authentication Flow

`CreateStream` and `CreateArrowStream` use the OAuth 2.0 client credentials flow:

1. SDK constructs authorization request with Unity Catalog privileges
2. Sends request to `{workspace_url}/oidc/v1/token` with client credentials
3. Token includes scoped permissions for the specific table
4. Token is attached to gRPC metadata as Bearer token
5. Fresh tokens are fetched automatically on each connection

### Personal Access Token Authentication (Private Preview)

> **Private Preview, opt-in.** PAT authentication for Zerobus requires
> server-side enablement. The API in this section is compiled only with the
> `zerobus_pat` build tag; a build without the tag behaves exactly as if PAT
> support did not exist.

To opt in, add the tag to every `go` command that builds your program:

```bash
go build -tags zerobus_pat ./...
go test -tags zerobus_pat ./...
```

`-tags` takes a comma-separated list, so add `zerobus_pat` to any tags your
build already sets. Without the tag, `CreateStreamWithPersonalAccessToken` does
not exist and a call to it fails to compile. pkg.go.dev and `go doc` build
documentation without custom tags, so they don't list it; this section and the
doc comment in `pat.go` describe it.

A build with the tag also needs an FFI archive built with the FFI's `pat-auth`
Cargo feature, which exports the PAT entry point; with any other archive it fails
at link time because `zerobus_sdk_create_stream_with_pat` is undefined. Tagged
releases that include `CreateStreamWithPersonalAccessToken` bundle such archives.
The archives committed to a source checkout can predate the feature; run
`go generate` in `go/` to rebuild them (see [Building from Source](#building-from-source)).
Builds without the tag never reference that symbol.

Use `CreateStreamWithPersonalAccessToken` to authenticate with a Databricks personal
access token (PAT). Create the PAT with the `zerobus` API scope in the workspace that
the Zerobus endpoint belongs to. The SDK sends it as a bearer token when it creates or
recovers a stream. It does not exchange, cache, or refresh the token, and never logs
it. Once the token expires or is revoked, creating or recovering the stream fails with
a non-retryable `ZerobusError`. `NewZerobusSdk` still takes a workspace URL argument;
PAT authentication does not use it.

Stream creation also fails with a non-retryable `ZerobusError`, before the token is
sent, for an empty or whitespace-only token, a token that contains a NUL byte or is
not valid UTF-8, and a token that contains a control character other than tab (such
as CR or LF) or DEL, which an HTTP header value cannot carry. The SDK sends any other
token exactly as given and does not trim it.

PAT authentication works with JSON and Protocol Buffer streams only. Arrow Flight
streams do not support it yet; use `CreateArrowStream` (OAuth),
`CreateArrowStreamWithFederatedToken`, or `CreateArrowStreamWithHeadersProvider` for them.

```go
options := zerobus.DefaultStreamConfigurationOptions()
options.RecordType = zerobus.RecordTypeJson

stream, err := sdk.CreateStreamWithPersonalAccessToken(
    zerobus.TableProperties{TableName: "catalog.schema.table"},
    os.Getenv("DATABRICKS_TOKEN"),
    options,
)
if err != nil {
    log.Fatal(err)
}
defer stream.Close()

for _, record := range records {
    // Queue only; do not wait for each record.
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Fatal(err)
    }
}
// Wait once for all pending acknowledgments.
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

See [`examples/json/pat/`](examples/json/pat/) for a complete working example; run
it with `go run -tags zerobus_pat .` from that directory.

### Custom Authentication

For advanced use cases, you can implement the `HeadersProvider` interface to supply your own authentication headers. This is useful for integrating with a different OAuth provider, using a centralized token caching service, or implementing alternative authentication mechanisms. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that token, not the one set with `WithProducerID`. For the threading, timeout, and lifetime rules of `GetHeaders`, see [`HeadersProvider`](#headersprovider).

> **Note:** The SDK uses the headers the provider returns and adds no `authorization` header
> of its own, so return the headers your endpoint needs to authenticate the request, usually
> `authorization`. Headers must pass gRPC metadata validation, and a `-bin` name is decoded
> from its standard base64 value and sent as binary metadata. On gRPC streams (JSON and
> Protobuf) the SDK does not add `x-databricks-zerobus-table-name` either, so include it
> when the endpoint needs it, as the built-in providers do for the Databricks endpoint. On
> Arrow Flight streams the SDK sets that header itself and ignores the provider's value. The
> default OAuth implementation is the reference for the built-in OAuth flow.

**Example:**

```go
import zerobus "github.com/databricks/zerobus-sdk/go"

// Implement the HeadersProvider interface.
type MyCustomAuthProvider struct {
    tableName string
}

func (p *MyCustomAuthProvider) GetHeaders() (map[string]string, error) {
    // Custom logic to fetch and cache a token would go here.
    return map[string]string{
        "authorization":                    "Bearer <your-token>",
        "x-databricks-zerobus-table-name": p.tableName,
    }, nil
}

func example(sdk *zerobus.ZerobusSdk, tableProps zerobus.TableProperties) error {
    customProvider := &MyCustomAuthProvider{tableName: "catalog.schema.table"}

    stream, err := sdk.CreateStreamWithHeadersProvider(
        tableProps,
        customProvider,
        nil,
    )
    if err != nil {
        return err
    }
    defer stream.Close()

    offset, err := stream.IngestRecordOffset(`{"data": "value"}`)
    if err != nil {
        return err
    }
    if err := stream.Flush(); err != nil {
        return err
    }
    log.Printf("Ingested at offset: %d", offset)
    return nil
}
```

**Common use cases:**

- **Token caching**: Implement custom token refresh logic
- **Alternative auth mechanisms**: Use different authentication providers
- **Dynamic credentials**: Fetch credentials on-demand from secret managers

### External-IdP Federation (e.g. Entra ID)

Authenticate with a token from an external identity provider, such as Microsoft Entra ID, instead of a Databricks OAuth client secret. You supply the current IdP token through an `IdpTokenSupplier`. The SDK exchanges it for a Zerobus-scoped Databricks token (RFC 8693 token exchange), caches the exchanged token, and refreshes it before it expires. The supplier is called only when a token must be minted or refreshed, not per record.

A federation policy must already be configured in Databricks. Two modes are supported:

- **Account-level federation** (the default): no Databricks service principal. The token's subject resolves to an identity synced into Databricks, for example through automatic identity management.
- **Workload identity federation** (`WithClientID`): authenticate as a Databricks service principal that has a federation policy and no secret.

```go
// Called only when the SDK must mint or refresh the Databricks token.
fetchEntraIDToken := func() (string, error) {
    // For example, use the Azure SDK's azidentity package or the client credentials grant.
    return getTokenFromEntraID()
}

// Workload identity federation; omit WithClientID for account-level federation.
token, err := zerobus.NewFederatedToken(fetchEntraIDToken, zerobus.WithClientID(spClientID))
if err != nil {
    log.Fatal(err)
}

stream, err := sdk.CreateStreamWithFederatedToken(
    zerobus.TableProperties{TableName: "catalog.schema.table"},
    token,
    options,
)
if err != nil {
    log.Fatal(err)
}
defer stream.Close()

for _, record := range records {
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

- Reuse one `FederatedToken` across streams for the same identity. Exchanged tokens are cached per table. For account-level federation the cache is per `FederatedToken` instance, so two instances never share a token. For workload identity federation it is per service principal client ID, so two instances with the same client ID share a token.
- The supplier must be safe for concurrent use. The SDK calls it from internal threads, including during stream recovery.
- A returned error is retried like a failed OAuth token request. Return a `*ZerobusError` with `IsRetryable: false` (it may be wrapped) for a permanent failure that should stop recovery. Returning an empty token or one containing a NUL byte is also a permanent failure, and a panic in the supplier is recovered and treated as a permanent failure.
- Set timeouts on the IdP request (for example `http.Client.Timeout`). The SDK can't interrupt the supplier, and the recovery timeout does not bound it, so a hung call could stall stream creation. While a call is stuck, the stream waits for it instead of starting another one.
- Arrow Flight streams use `CreateArrowStreamWithFederatedToken`.

See [`examples/json/federated`](examples/json/federated) for a runnable example.

## Persistent Streams (Beta)

A persistent stream (Eos) is a durable stream. The server records its identity and its committed offset. A stream can survive a process restart. Use `CreatePersistentStream` to open a new stream, and `ResumePersistentStream` to reconnect to it.

Persistent streams are Beta. The API can change in a minor release. Use them for evaluation, not for production workloads that cannot tolerate an API change.

Only JSON and Protocol Buffer records are supported. Avro is not supported.

### Create, save the stream ID, and resume

1. Create the stream.
2. Save `StreamID()` to durable storage.
3. Ingest records in a loop, then call `Flush()` once.
4. Close the stream.
5. After a restart, call `ResumePersistentStream` with the saved ID.
6. Read `ResumeWatermark()`. Ingest only the records above it.

```go
opts := zerobus.DefaultStreamConfigurationOptions()
opts.RecordType = zerobus.RecordTypeJson

stream, err := sdk.CreatePersistentStream(
    zerobus.TableProperties{TableName: tableName},
    clientID,
    clientSecret,
    opts,
)
if err != nil {
    log.Fatal(err)
}
saveStreamID(stream.StreamID()) // Persist the ID before you ingest.

for _, record := range records {
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Fatal(err)
    }
}
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
stream.Close()
```

To resume, pass the saved ID. The resumed stream numbers its offsets from `ResumeWatermark() + 1`:

```go
resumed, err := sdk.ResumePersistentStream(
    zerobus.TableProperties{TableName: tableName},
    savedID,
    clientID,
    clientSecret,
    opts,
)
if err != nil {
    log.Fatal(err)
}
defer resumed.Close()

start := 0
if watermark, ok := resumed.ResumeWatermark(); ok {
    start = int(watermark) + 1 // Records up to the watermark are committed.
}
```

Ingesting a record that the server already committed writes it again. Replay only the records above the watermark.

`CreateRetries` bounds the first open for both `CreatePersistentStream` and
`ResumePersistentStream`. A retried create can leave an orphaned stream if its
response is lost; set `CreateRetries` to 0 for a single create attempt. That also
limits a resume to one attempt, so use separate options for resume if it should
retry; a resume retry reuses the saved stream ID.

Use `CreatePersistentStreamWithHeadersProvider` and `ResumePersistentStreamWithHeadersProvider` for a custom `HeadersProvider`.

`StreamPausedMaxWaitTimeMs` has no effect on a persistent stream. After the server sends a close signal, a persistent stream reconnects at once and resumes from the committed offset. If you set the option, the SDK ignores it and logs a warning.

To number a new stream from an offset your records already use, set `OffsetIDSeed` on the options passed to a create call. The first record then gets that offset, and `ResumeWatermark()` returns the seed minus one. Offsets advance per ingest call, not per record: a batch from `IngestRecordsOffset` takes one offset for all its records. To replay by your source's numbers, send one record per `IngestRecordOffset` call, or keep your own map from batch offsets to source positions.

```go
seed := int64(1000)
opts := zerobus.DefaultStreamConfigurationOptions()
opts.RecordType = zerobus.RecordTypeJson
opts.OffsetIDSeed = &seed

stream, err := sdk.CreatePersistentStream(tableProps, clientID, clientSecret, opts)
// stream.ResumeWatermark() is 999, true; the first IngestRecordOffset returns 1000.
```

`OffsetIDSeed` accepts 0 to 2^62; a value outside that range is an error. Only the two persistent create calls honor it. Every other create call, including `CreateStreamWithFederatedToken` and `CreateStreamWithPersonalAccessToken`, and both resume calls, return an error when it is set, because a resumed stream continues at its committed offset. Clear it before you reuse the options for a resume. A server without seed support ignores a seed above 0, and the stream then fails on its first record.

A seed of 0 numbers the stream as nil does: no watermark, and the first record gets offset 0. It still counts as set, so the resume calls and the other create calls reject it.

A persistent stream follows the same concurrency rule as `ZerobusStream`: several goroutines can ingest on one stream, but `Close()` must not overlap other calls. Wait for those goroutines to return before you call `Close()`. To confirm that every record was acknowledged, call `Flush()` and check its error before `Close()`.

An `AckCallback` in the options works on a persistent stream as on `ZerobusStream`, for create and resume. See [Ack callback](#ack-callback-beta).

See [`examples/json/persistent`](examples/json/persistent) for a runnable example.

## Usage Guide

This section provides detailed step-by-step documentation. For a quick start, see [Quick Start](#quick-start). For working examples, see [Examples](#examples).

The SDK supports two approaches for data serialization:

1. **JSON** - Simpler approach that uses JSON strings. No schema generation required, making it ideal for quick prototyping. See [`examples/README.md`](examples/README.md) for a complete example.
2. **Protocol Buffers** - Type-safe approach with schema validation at compile time. Recommended for production use cases. This guide focuses on the Protocol Buffers approach.

For JSON-based ingestion, you can skip the schema generation step and directly pass JSON strings to `IngestRecordOffset()`.

### 1. Initialize the SDK

Create an SDK instance with your Zerobus server endpoint and workspace URL. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the format on each cloud.

```go
sdk, err := zerobus.NewZerobusSdk(
    serverEndpoint,
    workspaceURL,
)

if err != nil {
    log.Fatal(err)
}
defer sdk.Free()
```

#### Identifying your application in the user-agent header

The SDK sends `zerobus-sdk-go/<version>` as the HTTP `user-agent` header on
every Zerobus request. To append an application identifier for server-side
attribution, use `NewZerobusSdkWithOptions` and `WithApplicationName`:

```go
sdk, err := zerobus.NewZerobusSdkWithOptions(
    serverEndpoint,
    workspaceURL,
    zerobus.WithApplicationName("my-app/1.0"),
)
```

The SDK value becomes `zerobus-sdk-go/<version> my-app/1.0`. By convention,
application names use `<product>/<version>`. The existing
`NewZerobusSdk(endpoint, unityCatalogURL)` constructor remains available when
no options are needed.

To send a producer id, the name of the application or component that writes
the data, add `WithProducerID`. Unlike `WithApplicationName`, which names the
client software and its version (for example `my-app/1.0`), the producer id is
a stable name for the writer, with no version:

```go
sdk, err := zerobus.NewZerobusSdkWithOptions(
    serverEndpoint,
    workspaceURL,
    zerobus.WithProducerID("orders-writer"),
    zerobus.WithApplicationName("my-app/1.0"),
)
```

The SDK value becomes
`zerobus-sdk-go/<version> producer/orders-writer my-app/1.0`. The id is trimmed;
a blank id means no producer id, and the last `WithProducerID` wins. A trimmed
id longer than 128 bytes, or with a byte other than an ASCII letter, digit or
one of ``!#$%&'*+-.^_`|~/``, returns a non-retryable construction error. So does
a producer id with an application name that is not ASCII. A `user-agent` from a
headers provider must be ASCII: the SDK does not check it, and the server
drops a non-ASCII `user-agent`. If it holds a `producer/` token, the server uses
that token, not the one set with `WithProducerID`. A `user-agent` value returned
by a `HeadersProvider` is sent before the SDK value in the same header.

Every JSON/protobuf stream gets a dedicated gRPC connection by default. Pass
`WithConnectionPerStream(false)` to multiplex streams over one shared HTTP/2
connection. Arrow Flight streams already use dedicated connections and are
unaffected.

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking across every stream on that connection, reducing
aggregate throughput. Dedicated connections isolate that loss. For many
smaller, low-throughput streams, shared multiplexing is recommended to reduce
connection overhead.

### 2. Configure Authentication

The SDK handles authentication automatically. You just need to provide your OAuth credentials:

```go
clientID := os.Getenv("DATABRICKS_CLIENT_ID")
clientSecret := os.Getenv("DATABRICKS_CLIENT_SECRET")
```

See the examples directory for how to obtain OAuth credentials.

To authenticate with a Databricks personal access token instead (opt-in with the
`zerobus_pat` build tag), see
[Personal Access Token Authentication (Private Preview)](#personal-access-token-authentication-private-preview).

### 3. Create a Stream

Configure table properties and stream options:

```go
options := zerobus.DefaultStreamConfigurationOptions()
options.MaxInflightRequests = 10000
options.Recovery = true
options.RecoveryRetries = 4
options.RecordType = zerobus.RecordTypeJson

stream, err := sdk.CreateStream(
    zerobus.TableProperties{
        TableName: "catalog.schema.table",
    },
    clientID,
    clientSecret,
    options,
)
if err != nil {
    log.Fatal(err)
}
defer stream.Close()
```

### 4. Ingest Data

> **Acknowledgments and throughput.** Ingestion is asynchronous.
> `IngestRecordOffset()` returns as soon as the record is queued; the SDK sends it
> and tracks its acknowledgment in the background. To confirm records are durably
> committed, call `Flush()` — it returns once everything queued so far is
> acknowledged. The idiomatic flow is **ingest in a loop, then `Flush()`** (once
> for a bounded batch, or periodically for a long-running stream). Each ingest
> also returns the record's offset, and `WaitForOffset(offset)` blocks until that
> offset is acknowledged — handy when a specific record must be confirmed before
> continuing (acks are ordered, so waiting on the last offset confirms the whole
> run). Just avoid calling `WaitForOffset()` after every record in a tight loop,
> since that limits throughput to one record per round-trip.

**Idiomatic high-throughput flow: ingest in a loop, then `Flush()` once.**

```go
// Ingest many records without waiting between them.
for i := 0; i < 100000; i++ {
    jsonData := fmt.Sprintf(`{"id": %d, "timestamp": %d}`, i, time.Now().Unix())
    if _, err := stream.IngestRecordOffset(jsonData); err != nil {
        log.Printf("Record %d failed: %v", i, err)
        continue
    }
}

// Wait for ALL pending records to be acknowledged in a single call.
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

**Batch ingestion for even higher throughput:**

```go
// Ingest multiple records in one call (one offset for the whole batch).
records := []interface{}{
    `{"id": 1, "value": "first"}`,
    `{"id": 2, "value": "second"}`,
    `{"id": 3, "value": "third"}`,
}
batchOffset, err := stream.IngestRecordsOffset(records)
if err != nil {
    log.Fatal(err)
}
log.Printf("Batch queued with offset: %d", batchOffset)
// ... ingest more batches ...
if err := stream.Flush(); err != nil { // wait for everything at the end
    log.Fatal(err)
}
```

**Single record with explicit confirmation:**

```go
// JSON (string) - queues record and returns offset.
offset, err := stream.IngestRecordOffset(`{"id": 1, "value": "hello"}`)
if err != nil {
    log.Fatal(err)
}
log.Printf("Record queued at offset: %d", offset)

// WaitForOffset confirms this specific record before continuing. For bulk
// ingestion, prefer ingesting in a loop and calling Flush() once (see the
// high-throughput flow above).
if err := stream.WaitForOffset(offset); err != nil {
    log.Fatal(err)
}
```

**Concurrent ingestion with goroutines:**

```go
var wg sync.WaitGroup
errCh := make(chan error, 100)

for i := 0; i < 100; i++ {
    wg.Add(1)
    go func(id int) {
        defer wg.Done()

        data := fmt.Sprintf(`{"id": %d}`, id)
        offset, err := stream.IngestRecordOffset(data)
        if err != nil {
            errCh <- err
            return
        }
        log.Printf("Record %d queued at offset %d", id, offset)
    }(id)
}

wg.Wait()
close(errCh)

for err := range errCh {
    log.Printf("Ingestion error: %v", err)
}
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

**Concurrent ingestion with multiple streams:**

```go
var wg sync.WaitGroup
for partition := 0; partition < 4; partition++ {
    wg.Add(1)
    go func(p int) {
        defer wg.Done()

        // Each goroutine gets its own stream
        stream, err := sdk.CreateStream(tableProps, clientID, clientSecret, options)
        if err != nil {
            log.Fatal(err)
        }
        defer stream.Close()

        for i := p * 25000; i < (p+1)*25000; i++ {
            data := fmt.Sprintf(`{"id": %d}`, i)
            if _, err := stream.IngestRecordOffset(data); err != nil {
                log.Printf("Failed to ingest: %v", err)
                continue
            }
        }
        // The deferred Close() drops its error, so confirm durability here.
        if err := stream.Flush(); err != nil {
            log.Printf("partition %d: records not acknowledged: %v", p, err)
        }
    }(p)
}
wg.Wait()
```

### 5. Handle Acknowledgments

The recommended `IngestRecordOffset()` and `IngestRecordsOffset()` methods return offsets directly (after queuing):
- `IngestRecordOffset()` returns `int64`
- `IngestRecordsOffset()` returns `int64` (one offset for the entire batch)

```go
// Ingest and get offset, after queuing the record
offset, err := stream.IngestRecordOffset(data)
if err != nil {
    log.Fatal(err)
}
log.Printf("Record queued with offset: %d", offset)

// Wait for acknowledgment when needed
if err := stream.WaitForOffset(offset); err != nil {
    log.Fatal(err)
}
log.Printf("Record confirmed at offset: %d", offset)

// For batches, the method returns one offset for the entire batch
batch := []interface{}{data1, data2, data3}
batchOffset, err := stream.IngestRecordsOffset(batch)
if err != nil {
    log.Fatal(err)
}
log.Printf("Batch queued with offset: %d", batchOffset)

// Wait for the entire batch to be acknowledged
if err := stream.WaitForOffset(batchOffset); err != nil {
    log.Fatal(err)
}
log.Println("Batch confirmed")

// Idiomatic high-throughput flow: ingest in a loop, then Flush() once to
// confirm everything queued so far.
for i := 0; i < 1000; i++ {
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Printf("Record %d failed: %v", i, err)
    }
}

// Use Flush() to wait for all pending acknowledgments at once.
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

#### Ack callback (Beta)

To track acknowledgments without waiting, set `AckCallback` in the options. The
SDK calls `OnAck` once per ingest call that queued records, in offset order.
It calls `OnError` only when the stream fails: once for each pending record or
batch, with a `*ZerobusError` whose `IsRetryable` is always false (the error
from `Flush()` has the real classification). The stream has failed; call
`GetUnackedRecords()` before `Close()`, then send the records on a new stream.

Callbacks run on the SDK's shared background threads. One stream's callbacks
run one at a time; a callback shared by several streams can run concurrently,
and offsets are per stream, so use one callback value per stream to tell them
apart. Keep them short and safe for concurrent use with your code, and hand
longer work to a goroutine: a slow callback can delay `Flush()`, `Close()` and
other streams.

From a callback, call only `IngestRecordNowait()` or `IngestRecordsNowait()`.
Other stream and SDK methods, such as `CreateStream()`, are not supported there.
They can block on the SDK's thread. Do not rely on any call returning an error
from a callback. Do not call `Close()` from a callback:
it frees the stream without a flush, so its unacked records are lost, and it
blocks the SDK thread until calls that other goroutines are running on the
stream return (a `Flush()` can take up to `FlushTimeoutMs`). If another
goroutine is in `Close()` at the same time, the callback's `Close()` returns nil
at once. Hand recovery work, such as a resend or a new stream, to another
goroutine.

A panic in a callback is recovered and logged with its offset.

`Flush()` can return before the last `OnAck` has run. `Close()` waits for
pending callbacks, so read the state they update after `Close()` (after a
failure, `Close()` does not wait; see below):

```go
type ackCounter struct{ acked atomic.Int64 }

func (c *ackCounter) OnAck(offset int64) { c.acked.Store(offset + 1) }

func (c *ackCounter) OnError(offset int64, err error) {
    log.Printf("record at offset %d failed: %v", offset, err)
}

counter := &ackCounter{}
options := zerobus.DefaultStreamConfigurationOptions()
options.AckCallback = counter
stream, err := sdk.CreateStream(tableProps, clientID, clientSecret, options)
if err != nil {
    log.Fatal(err)
}
for _, record := range records {
    if _, err := stream.IngestRecordOffset(record); err != nil {
        log.Printf("ingest failed: %v", err)
    }
}
if err := stream.Flush(); err != nil {
    log.Printf("flush failed: %v", err)
}
if err := stream.Close(); err != nil {
    log.Printf("close failed: %v", err)
}
log.Printf("acknowledged %d records", counter.acked.Load())
```

`Close` waits for pending callbacks for up to `CallbackMaxWaitTimeMs`. Its
default (nil) is 5000 ms. To wait without a limit, take the address of a
variable: `forever := zerobus.CallbackWaitForever; options.CallbackMaxWaitTimeMs = &forever`.
If a callback still runs when the wait ends, `Close` returns, and the SDK frees
the native stream in the background once that callback returns. If the callback
never returns, the native stream is never freed: a leak for the life of the
process. No callback starts after `Close` returns. A second `Close`, including
one from a callback, returns nil at once. Call `Close` explicitly when you use a
callback; do not rely on the finalizer. After the stream fails, `Close` does not
wait, whatever `CallbackMaxWaitTimeMs` is: some `OnAck` and `OnError` calls may
not arrive. Use the error from `Flush()` and `GetUnackedRecords()` as
the source of truth for which records failed. See
[`examples/json/ack_callback/`](examples/json/ack_callback/).

### 6. Error Handling

Handle ingestion errors appropriately:

```go
offset, err := stream.IngestRecordOffset(data)
if err != nil {
    // Check if error is retryable
    if zerobusErr, ok := err.(*zerobus.ZerobusError); ok {
        if zerobusErr.Retryable() {
            // Transient error. The SDK recovers while Recovery is enabled and
            // has retries left; once they run out (or Recovery is off), every
            // ingest returns the same cause on a stream nothing will reopen.
            // Read GetUnackedRecords(), Close() the stream, and retry on a new one.
            log.Printf("Retryable error: %v", err)
        } else {
            // Fatal error, requires manual intervention
            log.Fatalf("Fatal error: %v", err)
        }
    }
}

log.Printf("Record queued at offset: %d", offset)
```

### 7. Close the Stream

Always close streams to ensure data is flushed:

```go
// Close gracefully (flushes automatically)
if err := stream.Close(); err != nil {
    log.Fatal(err)
}
```

If Flush or ingest fails, inspect unacked records before Close(). Close() nils the stream handle and frees native resources, so GetUnackedRecords() cannot be called afterward.

```go
if err := stream.Flush(); err != nil {
    unacked, unackedErr := stream.GetUnackedRecords()
    if unackedErr != nil {
        log.Printf("could not inspect unacked records: %v", unackedErr)
    } else {
        log.Printf("Failed to ack %d records", len(unacked))
    }
}
if err := stream.Close(); err != nil {
    log.Printf("close: %v", err)
}
```

## Configuration Options

### StreamConfigurationOptions

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `MaxInflightRequests` | `uint64` | 1,000,000 | Maximum number of in-flight requests. Maximum 576,460,752,303,423,487 on 64-bit targets and lower on 32-bit targets (a larger value fails stream creation with a non-retryable error, and so does a value below the maximum whose memory cannot be reserved; on Linux, the OS can still kill the process later if it overcommits memory) |
| `Recovery` | `bool` | true | Enable reconnects; when `CreateRetries` is nil, disabling recovery also disables retries on the first open. Explicit `CreateRetries` still applies when disabled. To disable, start from `DefaultStreamConfigurationOptions()` and set `Recovery` to false |
| `RecoveryTimeoutMs` | `uint64` | 15,000 | Timeout for recovery operations (ms) |
| `RecoveryBackoffMs` | `uint64` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `RecoveryRetries` | `uint32` | 4 | Reconnect retries; also first-open retries when `CreateRetries` is nil and recovery is enabled |
| `CreateRetries` | `*uint32` | nil | Allows up to this many first-open retries independently of recovery; nil uses `RecoveryRetries` when recovery is enabled, otherwise none. `RecoveryRetries = 0` uses the default of 4, including for the first open. An explicit `CreateRetries` of zero fails fast (including auth rejection without refresh); reconnects still use `RecoveryRetries` when enabled |
| `FlushTimeoutMs` | `uint64` | 300,000 | Timeout for flush operations (ms) |
| `ServerLackOfAckTimeoutMs` | `uint64` | 60,000 | Timeout waiting for server acks (ms) |
| `RecordType` | `int` | Proto | Record type: `RecordTypeProto` or `RecordTypeJson` |
| `StreamPausedMaxWaitTimeMs` | `*uint64` | nil | Max time to wait during graceful close when server sends pause signal (`nil` = wait full server duration, `0` = immediate, `x` = min(x, server_duration)) |
| `AckCallback` | `AckCallback` | nil | Receives `OnAck`/`OnError` calls in the background (Beta). See [Ack callback](#ack-callback-beta) |
| `CallbackMaxWaitTimeMs` | `*uint64` | nil | Max time `Close` waits for pending ack callbacks (`nil` = 5000 ms, `x` = x ms, `CallbackWaitForever` = no limit) (Beta) |
| `OffsetIDSeed` | `*int64` | nil | Offset of the first record of a new persistent stream, from 0 to 2^62. Only `CreatePersistentStream` and `CreatePersistentStreamWithHeadersProvider` accept it; other calls return an error. See [Persistent Streams](#persistent-streams-beta). |

To retry the first open without reconnects, start from
`DefaultStreamConfigurationOptions()` and set `Recovery = false` and
`CreateRetries` to the desired count. A zero-value options struct with only
`Recovery = false` and `CreateRetries` set is treated as recovery enabled.

**Example:**

```go
options := zerobus.DefaultStreamConfigurationOptions()
options.MaxInflightRequests = 50000
options.RecoveryRetries = 10
options.FlushTimeoutMs = 600000
options.RecordType = zerobus.RecordTypeJson
```

## Error Handling

The SDK categorizes errors as **retryable** or **non-retryable**:

### Retryable Errors
Auto-recovered if `Recovery` is enabled:
- Network failures
- Connection timeouts
- Temporary server errors
- Stream closed by a retryable transport or server failure. The SDK recovers only while `Recovery` is enabled and has retries left; once it stops, every ingest returns the stored cause — read `GetUnackedRecords()`, `Close()` the stream, and retry on a new one. For a `ZerobusPersistentStream`, `Close()` it, call `ResumePersistentStream` with the saved ID, and replay only the records above the resumed stream's `ResumeWatermark()`.

### Non-Retryable Errors
Require manual intervention. Correct the condition before reopening or retrying:
- Invalid OAuth credentials
- Invalid table name
- Schema mismatch
- Authentication failure
- Permission denied
- `FailedPrecondition` - The server is not in the state the operation requires, for example ingestion blocked for the workspace. Reconnecting cannot change that state

**Check if an error is retryable:**

```go
offset, err := stream.IngestRecordOffset(data)
if err != nil {
    if zerobusErr, ok := err.(*zerobus.ZerobusError); ok {
        if zerobusErr.Retryable() {
            // The SDK recovers while Recovery is enabled and has retries left.
            // Once they run out (or Recovery is off), recreate the stream:
            // read GetUnackedRecords(), Close() this one, and retry on a new one.
            log.Printf("Retryable error: %v", err)
            // Optionally implement custom retry logic
        } else {
            log.Fatalf("Fatal error, manual intervention needed: %v", err)
        }
    }
}
```

## Examples

The `examples/` directory contains complete, runnable examples organized by format and ingestion pattern:

**JSON Examples:**
- **`examples/json/single/`** - Single record ingestion with JSON
- **`examples/json/batch/`** - Batch ingestion with JSON
- **`examples/json/federated/`** - JSON ingestion authenticated with external-IdP federation (Microsoft Entra ID)
- **`examples/json/ack_callback/`** - Ack callback (Beta) with JSON
- **`examples/json/pat/`** - JSON ingestion authenticated with a personal access token (Private Preview; build with `-tags zerobus_pat` and set `DATABRICKS_TOKEN` instead of the OAuth client credentials)

**Protocol Buffer Examples:**
- **`examples/proto/single/`** - Single record ingestion with protobuf
- **`examples/proto/batch/`** - Batch ingestion with protobuf

**Arrow Flight Examples:**
- **`examples/arrow/`** - Arrow RecordBatch ingestion via Arrow Flight protocol

**To run an example:**

```bash
# Navigate to an example directory
cd examples/json/single

# Set your credentials
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export DATABRICKS_CLIENT_ID="your-client-id"
export DATABRICKS_CLIENT_SECRET="your-client-secret"
export ZEROBUS_TABLE_NAME="catalog.schema.table"

# Run the example
go run main.go
```

Each example includes detailed comments and demonstrates best practices for production use. See [`examples/README.md`](examples/README.md) for complete setup instructions, prerequisites, and detailed comparisons between examples.

## Arrow Flight Ingestion

Ingest Apache Arrow RecordBatches directly into Databricks Delta tables using the Arrow Flight protocol. Use this if your pipeline already works with Arrow data. For JSON or Protocol Buffers, use `ZerobusStream`.

See [`examples/arrow/`](examples/arrow/) for a complete working example.

### Quick Start

```go
// 1. Create the SDK (same as always)
sdk, err := zerobus.NewZerobusSdk(endpoint, ucURL)
if err != nil { log.Fatal(err) }
defer sdk.Free()

// 2. Serialize your Arrow schema to IPC bytes (no data batches)
var schemaBuf bytes.Buffer
w := ipc.NewWriter(&schemaBuf, ipc.WithSchema(schema))
if err := w.Close(); err != nil { log.Fatal(err) }

// 3. Create the Arrow stream
stream, err := sdk.CreateArrowStream(
    "catalog.schema.table",
    schemaBuf.Bytes(),
    clientID, clientSecret,
    zerobus.DefaultArrowStreamConfigurationOptions(),
)
if err != nil { log.Fatal(err) }
defer stream.Close()

// 4. Serialize a RecordBatch and ingest it
var batchBuf bytes.Buffer
w = ipc.NewWriter(&batchBuf, ipc.WithSchema(schema))
if err := w.Write(rec); err != nil { log.Fatal(err) }
if err := w.Close(); err != nil { log.Fatal(err) }

offset, err := stream.IngestBatch(batchBuf.Bytes())
if err != nil { log.Fatal(err) }

// 5. Wait for acknowledgment
if err := stream.WaitForOffset(offset); err != nil { log.Fatal(err) }
```

### Schema and Batch Serialization

`CreateArrowStream` takes Arrow IPC stream bytes containing only the schema — write with `ipc.NewWriter` and close without writing any batches.

`IngestBatch` takes Arrow IPC stream bytes containing exactly one RecordBatch — write the schema, write one batch, then close.

The schema must match the target Delta table's column names and types.

### Custom Authentication

PAT authentication works with JSON and Protocol Buffer streams only. Arrow Flight
streams do not support it yet; use `CreateArrowStream` (OAuth),
`CreateArrowStreamWithFederatedToken`, or `CreateArrowStreamWithHeadersProvider` for them.
A headers provider follows the same pattern as `CreateStreamWithHeadersProvider`:

```go
stream, err := sdk.CreateArrowStreamWithHeadersProvider(
    "catalog.schema.table",
    schemaIPC,
    &MyCustomAuthProvider{},
    zerobus.DefaultArrowStreamConfigurationOptions(),
)
```

### Unacked Batches

If Flush fails, inspect unacked batches before Close(). Close() frees the handle.

```go
if err := stream.Flush(); err != nil {
    unacked, _ := stream.GetUnackedBatches()
    // re-ingest unacked on a new stream, then Close() the failed stream
}
```

### ArrowStreamConfigurationOptions

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `MaxInflightBatches` | `uint64` | 1,000 | Maximum in-flight batches. Maximum 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit targets (a larger value fails stream creation with a non-retryable error) |
| `Recovery` | `RecoverySetting` | RecoveryEnabled | Enable reconnects; when `CreateRetries` is nil, `RecoveryDisabled` also disables retries on the first open. Explicit `CreateRetries` still applies when disabled |
| `RecoveryTimeoutMs` | `uint64` | 15,000 | Timeout per recovery attempt (ms) |
| `RecoveryBackoffMs` | `uint64` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s; a server-initiated rotation waits 0.5 to 1.5 times this value |
| `RecoveryRetries` | `uint32` | 4 | Reconnect retries; also first-open retries when `CreateRetries` is nil and recovery is enabled |
| `CreateRetries` | `*uint32` | nil | Allows up to this many first-open retries independently of recovery; nil uses `RecoveryRetries` when recovery is enabled, otherwise none. `RecoveryRetries = 0` uses the default of 4, including for the first open. An explicit `CreateRetries` of zero fails fast (including auth rejection without refresh); reconnects still use `RecoveryRetries` when enabled |
| `ServerLackOfAckTimeoutMs` | `uint64` | 60,000 | Server ack timeout (ms) |
| `FlushTimeoutMs` | `uint64` | 300,000 | Flush timeout (ms) |
| `ConnectionTimeoutMs` | `uint64` | 30,000 | Connection timeout (ms) |
| `IPCCompression` | `IPCCompressionType` | IPCCompressionZstd | IPC compression codec |

`RecoverySetting`: `RecoveryEnabled` (default), `RecoveryDisabled`

`IPCCompressionType`: `IPCCompressionZstd` (default), `IPCCompressionLZ4Frame`, `IPCCompressionNone`. The zero value, `IPCCompressionDefault`, also means ZSTD; set `IPCCompressionNone` to send uncompressed payloads.

```go
opts := zerobus.DefaultArrowStreamConfigurationOptions()
opts.RecoveryRetries = 10
opts.IPCCompression = zerobus.IPCCompressionLZ4Frame
```

## Tests

Tests are located in the repository and can be run using:

```bash
# Run all tests
go test ./...

# Run tests with verbose output
go test -v ./...

# Run tests with coverage
go test -cover ./...

# Run specific test file
go test -v ./ffi_test.go

# Include the PAT tests (needs an FFI archive built with pat-auth)
go test -tags zerobus_pat ./...
```

The test suite includes:
- **Unit tests** - Test individual functions and components
- **FFI tests** - Test the CGO bindings to Rust
- **Integration tests** - Test end-to-end functionality

## Best Practices

1. **Reuse SDK Instances** - Create one `ZerobusSdk` per application and reuse for multiple streams
2. **Always Close Streams** - Use `defer stream.Close()` to release the stream. A deferred `Close()` drops its error, so call `Flush()` and check its error to confirm that every record was acknowledged
3. **Ingest, then `Flush()`** - `IngestRecordOffset()`/`IngestRecordsOffset()` return as soon as the record is queued and track acknowledgment in the background. The idiomatic flow is to ingest in a loop and call `Flush()` to confirm durability. Use `WaitForOffset()` when a specific record must be confirmed before continuing (acks are ordered, so the last offset confirms the whole group). Just avoid calling `WaitForOffset()` after every record in a tight loop, since that limits throughput to one record per round-trip.
4. **Choose the Right Ingestion Method**:
   - Use `IngestRecordsOffset()` for high throughput batch ingestion
   - Use `IngestRecordOffset()` when processing records individually
   - Both return offsets directly; use `WaitForOffset()` to explicitly wait for acknowledgments
   - The older `IngestRecord()` method is deprecated
5. **Tune Inflight Limits** - Adjust `MaxInflightRequests` based on memory and throughput needs
6. **Enable Recovery** - Always set `Recovery: true` in production environments
7. **Use Batch Ingestion** - For high throughput, ingest many records before calling `Flush()`
8. **Monitor Errors** - Log and alert on non-retryable errors
9. **Use Protocol Buffers for Production** - More efficient than JSON for high-volume scenarios
10. **Secure Credentials** - Never hardcode secrets; use environment variables or secret managers
11. **Test Recovery** - Simulate failures to verify your error handling logic
12. **Concurrent ingestion** - One stream can be used from multiple goroutines for ingest. Wait for those workers to finish before `Close()`, `Flush()`, or recreating the stream: records ingested during `Close()` can fail. `ZerobusStream.Close()` waits for calls already running on the stream, and later calls return a "Stream has been closed" error. On a `ZerobusArrowStream`, concurrent Close/ingest can race native-handle destruction. Create separate streams when you want independent tables, credentials, or failure isolation.

## Migration Guide

### Migrating from IngestRecord (Deprecated) to IngestRecordOffset

As of v0.2.0, the `IngestRecord()` method is deprecated in favor of the simpler `IngestRecordOffset()` method. Both APIs continue to work, but we recommend migrating to the new API.

**Old API (Deprecated but still works):**
```go
// IngestRecord queues the record and returns a RecordAck wrapper
ack, err := stream.IngestRecord(`{"id": 1, "message": "Hello"}`)
if err != nil {
    log.Fatal(err)
}

// Await() blocks until the server acknowledges the record
offset, err := ack.Await()
if err != nil {
    log.Fatal(err)
}
log.Printf("Ingested and acknowledged at offset %d", offset)
```

**New API (Recommended):**
```go
// Ingest and get offset directly
offset, err := stream.IngestRecordOffset(`{"id": 1, "message": "Hello"}`)
if err != nil {
    log.Fatal(err)
}
log.Printf("Ingested at offset %d", offset)

// Optionally wait for server acknowledgment
if err := stream.WaitForOffset(offset); err != nil {
    log.Fatal(err)
}
log.Printf("Record acknowledged at offset %d", offset)
```

**Why migrate?**
- Simpler API with fewer lines of code
- More idiomatic Go (direct return values)
- Explicit control over when to wait for acknowledgments
- No wrapper types to understand
- Better performance (don't wait unless you need to)

**Note:** `IngestRecordOffset()` returns immediately after queuing the record. Use `WaitForOffset()` to explicitly wait for server acknowledgment when needed. For concurrent ingestion, use goroutines:

```go
var wg sync.WaitGroup
for i := 0; i < 100; i++ {
    wg.Add(1)
    go func(record string) {
        defer wg.Done()
        offset, err := stream.IngestRecordOffset(record)
        if err != nil {
            log.Printf("Failed: %v", err)
            return
        }
        log.Printf("Ingested at offset %d", offset)
    }(myRecord)
}
wg.Wait()
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
```

## API Reference

### `ZerobusSdk`

Main entry point for the SDK.

**Constructor:**
```go
func NewZerobusSdk(zerobusEndpoint, unityCatalogURL string) (*ZerobusSdk, error)

func NewZerobusSdkWithOptions(
    zerobusEndpoint, unityCatalogURL string,
    opts ...SdkOption,
) (*ZerobusSdk, error)

func WithApplicationName(name string) SdkOption

func WithProducerID(id string) SdkOption

func WithConnectionPerStream(enabled bool) SdkOption
```

Creates a new SDK instance.

- `zerobusEndpoint` - Zerobus gRPC service endpoint
- `unityCatalogURL` - Your Databricks workspace URL, used for Unity Catalog and OAuth
- `SdkOption` - An optional SDK-construction setting passed to
  `NewZerobusSdkWithOptions`
- `WithApplicationName` - Appends a trimmed application identifier to the SDK
  value in the user-agent, `zerobus-sdk-go/<version>[ producer/<id>][ <name>]`;
  blank names are ignored
- `WithProducerID` - Adds a `producer/<id>` token to the user-agent, right after
  the SDK prefix and before the application name; a blank id means no
  producer id. A `user-agent` value returned by a `HeadersProvider` is sent
  before the SDK value in the same header. A `user-agent` from a headers
  provider must be ASCII: the SDK does not check it, and the server drops a
  non-ASCII `user-agent`. If it holds a `producer/` token, the server uses that
  token, not the one set with `WithProducerID`
- `WithConnectionPerStream` - Controls whether each JSON/protobuf stream gets a
  dedicated gRPC connection. The default is `true`; pass `false` to share one
  HTTP/2 connection

The original `NewZerobusSdk` constructor remains available. Use
`NewZerobusSdkWithOptions` when the application should identify itself in
requests:

```go
sdk, err := zerobus.NewZerobusSdkWithOptions(
    serverEndpoint,
    workspaceURL,
    zerobus.WithApplicationName("my-app/1.0"),
)
```

This example sends `zerobus-sdk-go/<version> my-app/1.0` as the SDK value in the
user-agent.
Invalid UTF-8, NUL bytes, and values that are invalid in an HTTP header return
a non-retryable construction error.

**Methods:**

```go
func (sdk *ZerobusSdk) CreateStream(
    tableProps TableProperties,
    clientID, clientSecret string,
    options *StreamConfigurationOptions,
) (*ZerobusStream, error)
```

Creates a new ingestion stream with OAuth authentication.

```go
func (sdk *ZerobusSdk) CreateStreamWithHeadersProvider(
    tableProps TableProperties,
    headersProvider HeadersProvider,
    options *StreamConfigurationOptions,
) (*ZerobusStream, error)
```

Creates a new ingestion stream with a custom headers provider for advanced authentication. Use this when you need custom authentication logic (e.g., custom token caching, or alternative auth providers).

**Example:**
```go
provider := &MyCustomAuthProvider{}
stream, err := sdk.CreateStreamWithHeadersProvider(
    tableProps,
    provider,
    options,
)
```

```go
func (sdk *ZerobusSdk) CreateStreamWithFederatedToken(
    tableProps TableProperties,
    token *FederatedToken,
    options *StreamConfigurationOptions,
) (*ZerobusStream, error)
```

Creates a new ingestion stream authenticated by external-IdP token federation (for example Microsoft Entra ID). See [External-IdP Federation](#external-idp-federation-eg-entra-id).

```go
func (sdk *ZerobusSdk) CreateStreamWithPersonalAccessToken(
    tableProps TableProperties,
    token string,
    options *StreamConfigurationOptions,
) (*ZerobusStream, error)
```

**Private Preview** (requires server-side enablement; compiled only with the
`zerobus_pat` build tag). Creates a new JSON or Protocol Buffer ingestion stream
authenticated with a Databricks personal access token created with the `zerobus` API
scope. The SDK cannot refresh the token. An empty token, or one containing a NUL byte,
invalid UTF-8, or a byte that an HTTP header value cannot carry, fails stream creation;
a rejected, expired, or revoked token fails stream creation or recovery. All of these
are non-retryable `ZerobusError`s. Not available for Arrow Flight streams. See
[Personal Access Token Authentication](#personal-access-token-authentication-private-preview).

```go
func (sdk *ZerobusSdk) Free()
```

Explicitly releases SDK resources. Called automatically by finalizer.

### `FederatedToken`

The federated identity for `CreateStreamWithFederatedToken` and `CreateArrowStreamWithFederatedToken`. Create it with `NewFederatedToken`; a nil or zero-value token fails with a non-retryable error. Immutable and safe for concurrent use.

```go
func NewFederatedToken(supplier IdpTokenSupplier, opts ...FederatedTokenOption) (*FederatedToken, error)
```

Creates a `FederatedToken` for account-level federation, or workload identity federation with `WithClientID`. Returns an error if `supplier` is nil or an option is invalid.

```go
func WithClientID(clientID string) FederatedTokenOption
```

Selects workload identity federation as the Databricks service principal with the given client ID. The client ID must not be empty.

```go
type IdpTokenSupplier func() (string, error)
```

Returns the current external IdP token. Called only on a token cache miss or refresh, from internal SDK threads, so it must be safe for concurrent use. Errors are retryable unless the error is (or wraps) a `*ZerobusError` with `IsRetryable: false`. An empty token, or one containing a NUL byte, is a permanent failure. Set timeouts on the IdP request: the SDK can't interrupt the supplier.

### `ZerobusStream`

Represents an active bidirectional streaming connection.

**Methods:**

```go
func (st *ZerobusStream) IngestRecordOffset(payload interface{}) (int64, error)
```

Sends a record to the Zerobus server for ingestion. This method queues the record and returns an offset that identifies the record's position in the ingestion sequence. The offset can later be used to wait for server acknowledgment that the record has been durably written.

**What happens:**
1. Your record is queued for transmission to the server
2. An offset (logical sequence number) is assigned to the record
3. The offset is returned immediately - you don't need to wait for server acknowledgment
4. Use `WaitForOffset()` when you need to confirm the server has durably stored the record

Accepts either:
- `string` for JSON-encoded records
- `[]byte` for Protocol Buffer-encoded records

**Example:**
```go
// Send record and get its offset
offset, err := stream.IngestRecordOffset(`{"id": 1}`)
if err != nil {
    log.Fatal(err)
}
log.Printf("Record queued with offset %d", offset)

// Later, wait for server confirmation
if err := stream.WaitForOffset(offset); err != nil {
    log.Fatal(err)
}
log.Println("Server confirmed record is durable")
```

```go
func (st *ZerobusStream) IngestRecordsOffset(records []interface{}) (int64, error)
```

Sends multiple records to the server in a single batch operation. This is more efficient than sending records individually when you have many records to ingest. Returns one offset for the whole batch.

**What happens:**
1. All records in the batch are queued for transmission as a single unit
2. The entire batch is assigned one offset
3. That single offset is returned
4. Use `WaitForOffset()` with that offset to confirm the entire batch is durable

Accepts a slice where each element is either:
- `string` for JSON-encoded records
- `[]byte` for Protocol Buffer-encoded records

All records in the batch must be of the same type. Returns one offset for the batch, or `-1` if the batch is empty.

**Example:**
```go
// Send batch of records - the entire batch gets ONE offset
records := []interface{}{
    `{"id": 1, "value": "first"}`,
    `{"id": 2, "value": "second"}`,
    `{"id": 3, "value": "third"}`,
}
batchOffset, err := stream.IngestRecordsOffset(records)
if err != nil {
    log.Fatal(err)
}
log.Printf("Batch queued with offset %d", batchOffset)

// Wait for server to acknowledge the entire batch
if err := stream.WaitForOffset(batchOffset); err != nil {
    log.Fatal(err)
}
log.Println("Entire batch confirmed by server")
```

```go
func (st *ZerobusStream) WaitForOffset(offset int64) error
```

Waits for the server to acknowledge that a specific record has been durably written. This method blocks until the server confirms the record at the given offset is persisted, or returns an error if the record fails.

**When to use:**
- After sending critical records that must be confirmed before proceeding
- To implement checkpoint-based processing (wait for batches at certain intervals)
- When you need explicit confirmation before marking work as complete

Unlike `Flush()` which waits for all pending records, this waits only for a specific offset, allowing more granular control.

> Use `WaitForOffset()` when a specific record must be confirmed before
> continuing; acks are ordered, so waiting on the last offset of a group confirms
> all prior offsets too. For bulk durability, prefer ingesting in a loop and
> calling `Flush()` once. Avoid calling `WaitForOffset()` after every record in a
> tight loop, since that limits throughput to one record per round-trip.

**Example:**
```go
// Send multiple records
_, _ = stream.IngestRecordOffset(`{"id": 1}`)
_, _ = stream.IngestRecordOffset(`{"id": 2}`)
offset3, err := stream.IngestRecordOffset(`{"id": 3}`)
if err != nil {
    log.Fatal(err)
}

// Only wait for confirmation that record 3 is durable
// (records 1 and 2 will also be durable since offsets are sequential)
if err := stream.WaitForOffset(offset3); err != nil {
    log.Printf("Record at offset %d failed: %v", offset3, err)
}
log.Println("All three records confirmed by server")
```

```go
func (st *ZerobusStream) GetUnackedRecords() ([]interface{}, error)
```

Returns a snapshot of all records that have been sent to the server but not yet confirmed as durably written.

**IMPORTANT:** Call this on a failed stream before `Close()`. `Close()` nils the handle and frees native resources, so a later `GetUnackedRecords()` call fails with "Stream has been closed". An active stream also returns an error.

**What you get:**
- A copy of all pending records still waiting for server acknowledgment
- Empty slice if all records have been acknowledged
- Each element is either `string` (JSON) or `[]byte` (protobuf)

**When to use:**
- After a terminal Flush or ingest failure, before `Close()`
- Not after `Close()`, which releases the stream handle

**Note:** This creates a memory snapshot of pending data. For large numbers of unacked records, this can temporarily increase memory usage.

**Example:**
```go
if err := stream.Flush(); err != nil {
    unacked, err := stream.GetUnackedRecords()
    if err != nil {
        log.Printf("could not inspect unacked records: %v", err)
    } else {
        log.Printf("%d records failed to be acknowledged", len(unacked))
    }
}
if closeErr := stream.Close(); closeErr != nil {
    log.Printf("close: %v", closeErr)
}
```

```go
func (st *ZerobusStream) IngestRecord(payload interface{}) (*RecordAck, error)
```

**Deprecated:** Use `IngestRecordOffset()` instead for a simpler API.

This method exists for backwards compatibility. It ingests a record and returns a `*RecordAck` that wraps the offset (available immediately).

**Example:**
```go
ack, err := stream.IngestRecord(`{"id": 1}`)
if err != nil {
    log.Fatal(err)
}
offset, err := ack.Await()  // Blocks until the server acknowledges
```

```go
func (st *ZerobusStream) Flush() error
```

Waits for the server to acknowledge all records that have been sent. This ensures that all pending records are durably written before continuing. Blocks until all in-flight records receive confirmation from the server.

**When to use:**
- Before closing a stream to ensure no data is lost
- At checkpoints where you need to guarantee all previous records are durable
- When you want to wait for everything, not just specific offsets

**Example:**
```go
// Send many records
for i := 0; i < 1000; i++ {
    if _, err := stream.IngestRecordOffset(data); err != nil {
        log.Fatalf("Ingest failed: %v", err)
    }
}

// Wait for all of them to be confirmed
if err := stream.Flush(); err != nil {
    log.Fatal(err)
}
log.Println("All 1000 records confirmed by server")
```

```go
func (st *ZerobusStream) Close() error
```

Gracefully shuts down the stream, first waiting for all pending records to be acknowledged, then releasing resources. Always call this when done with a stream to avoid data loss.

**What happens:**
1. Waits for all pending records to be acknowledged (like calling `Flush()`)
2. Closes the connection to the server
3. Frees SDK resources

With an `AckCallback`, it also waits for pending callbacks (see
[`AckCallback`](#ackcallback)).

Always use `defer stream.Close()` to ensure cleanup even if errors occur.

### `ZerobusPersistentStream`

A durable stream (Eos). Beta: the API can change in a minor release. Open one with `ZerobusSdk.CreatePersistentStream`, `CreatePersistentStreamWithHeadersProvider`, `ResumePersistentStream`, or `ResumePersistentStreamWithHeadersProvider`.

| Method | Description |
|--------|-------------|
| `StreamID() string` | Returns the durable stream ID. Save it to resume the stream. Captured when the stream opens. |
| `ResumeWatermark() (int64, bool)` | On a resume, returns the committed offset captured when the stream opened. On a create with `OffsetIDSeed` above 0, returns the seed minus one, also on a resume before the first commit. Otherwise returns `false`. A stream with watermark W numbers its offsets from W+1. |
| `IngestRecordOffset(payload interface{}) (int64, error)` | Queues one record and returns its offset. The payload is `[]byte` (Protocol Buffer) or `string` (JSON). Does not wait for the acknowledgment. |
| `IngestRecordsOffset(records []interface{}) (int64, error)` | Queues a batch and returns one offset for the batch. All records must have the same type. An empty batch returns `-1` and no error. |
| `WaitForOffset(offset int64) error` | Blocks until the server acknowledges the offset. Acks are ordered, so waiting on the last offset confirms the earlier ones. |
| `Flush() error` | Blocks until every pending record is acknowledged. |
| `IsClosed() bool` | Reports whether the stream is closed. A close that has started counts as closed. |
| `Close() error` | Flushes pending records, then closes and frees the stream. Calling it again returns `nil`. |

Constructors on `ZerobusSdk`:

| Method | Description |
|--------|-------------|
| `CreatePersistentStream(tableProps, clientID, clientSecret, options)` | Opens a new stream with OAuth credentials. |
| `ResumePersistentStream(tableProps, streamID, clientID, clientSecret, options)` | Reconnects to a stream by ID. The ID must not be empty. |
| `CreatePersistentStreamWithHeadersProvider(tableProps, headersProvider, options)` | Opens a new stream with a custom `HeadersProvider`. |
| `ResumePersistentStreamWithHeadersProvider(tableProps, streamID, headersProvider, options)` | Reconnects to a stream by ID with a custom `HeadersProvider`. |

### `RecordAck` (Deprecated)

**Deprecated:** This type is maintained for backwards compatibility only. Use `IngestRecordOffset()` instead of `IngestRecord()` to get the offset directly.

Represents an acknowledgment for an ingested record. The offset is available immediately after ingestion.

**Methods:**

```go
func (ack *RecordAck) Await() (int64, error)
```

Returns the offset after waiting for server durability via `WaitForOffset()`. This is not immediate. Use `Offset()` when you only need the queued offset without waiting.

**Example:**
```go
ack, err := stream.IngestRecord(data)  // Deprecated
if err != nil {
    log.Fatal(err)
}
offset, err := ack.Await()  // Blocks until the server acknowledges
```

**Prefer the new API:**
```go
offset, err := stream.IngestRecordOffset(data)  // Recommended
```

### `HeadersProvider`

Interface for providing custom authentication headers.

```go
type HeadersProvider interface {
    // GetHeaders returns authentication headers.
    // Called by the SDK when authentication is needed.
    GetHeaders() (map[string]string, error)
}
```

`GetHeaders` may be called from an internal SDK thread. One call runs at a time per stream; the SDK cannot interrupt it, so put a timeout inside it. A call can still be running after a failed create returns; state it uses must stay valid until it returns. A call from a failed create can still be running when a later create calls the same provider, so calls can overlap; make the provider safe for concurrent calls. A provider shared by several streams can also get concurrent calls. An error, a header name or value containing a NUL byte, or a panic fails the request, and no headers are sent for it.

**Example implementation:**
```go
type CustomProvider struct{}

func (p *CustomProvider) GetHeaders() (map[string]string, error) {
    return map[string]string{
        "authorization": "Bearer token",
        "x-databricks-zerobus-table-name": "catalog.schema.table",
    }, nil
}
```

### `AckCallback`

Receives acknowledgments in the background (Beta). Set it on
`StreamConfigurationOptions.AckCallback`. See [Ack callback](#ack-callback-beta)
for when and where it is called.

```go
type AckCallback interface {
    // OnAck is called when the server acknowledges the records up to offset.
    OnAck(offset int64)
    // OnError is called for each pending record or batch when the stream fails.
    OnError(offset int64, err error)
}
```

### `TableProperties`

Configuration for the target table.

```go
type TableProperties struct {
    TableName       string
    DescriptorProto []byte
}
```

- `TableName` - Full table name (e.g., "catalog.schema.table")
- `DescriptorProto` - Optional Protocol buffer descriptor loaded from generated files (required for Proto record type, nil for JSON)

### `ProtoSchema`

A table's protobuf schema, built from its Unity Catalog metadata. Safe for concurrent use; `Free` must not overlap other calls. Copies of a `ProtoSchema` share one schema, so `Free` on any of them frees it for all.

| Function or method | Description |
|--------------------|-------------|
| `NewProtoSchemaFromUCJSON(ucTableJSON string) (*ProtoSchema, error)` | Builds the schema from the body of `GET /api/2.1/unity-catalog/tables/{full_name}`. |
| `DescriptorProto() []byte` | Returns a copy of the serialized `DescriptorProto`. Set it as `TableProperties.DescriptorProto`. Nullable fields set `proto3_optional` in a proto2 message, which `protodesc.NewFile` rejects; clear `Proto3Optional` on every field before you build a `protoreflect` descriptor from it. A `MAP` inside a `STRUCT` also needs its map entry renamed; see [Protocol Buffers Without a `.proto` File](#protocol-buffers-without-a-proto-file). |
| `EncodeJSON(recordJSON string) ([]byte, error)` | Encodes one JSON record to protobuf bytes. See [Protocol Buffers Without a `.proto` File](#protocol-buffers-without-a-proto-file) for the value forms. |
| `Free()` | Releases the native schema. Calling it again does nothing. |

### `StreamConfigurationOptions`

Stream behavior configuration. See [Configuration Options](#configuration-options) for details.

### `ZerobusError`

Error type for all SDK operations.

```go
type ZerobusError struct {
    Message     string
    IsRetryable bool
}
```

**Methods:**

```go
func (e *ZerobusError) Error() string
```

Returns the error message.

```go
func (e *ZerobusError) Retryable() bool
```

Returns `true` if the error can be automatically recovered by the SDK.

### `ZerobusArrowStream`

Represents an active Arrow Flight ingestion stream.

**Methods:**

```go
func (s *ZerobusArrowStream) IngestBatch(ipcBytes []byte) (int64, error)
```

Ingests an Arrow RecordBatch serialized as Arrow IPC stream bytes. Returns the logical offset.

```go
func (s *ZerobusArrowStream) WaitForOffset(offset int64) error
```

Blocks until the server acknowledges the batch at the given offset.

```go
func (s *ZerobusArrowStream) Flush() error
```

Waits for all pending batches to be acknowledged.

```go
func (s *ZerobusArrowStream) Close() error
```

Flushes and closes the stream.

```go
func (s *ZerobusArrowStream) GetUnackedBatches() ([][]byte, error)
```

Returns unacknowledged batches as Arrow IPC bytes. Call on a failed stream before `Close()`.

### `ArrowStreamConfigurationOptions`

Arrow stream configuration. See [ArrowStreamConfigurationOptions](#arrowstreamconfigurationoptions) for details.

**`ZerobusSdk` Arrow methods:**

```go
func (s *ZerobusSdk) CreateArrowStream(
    tableName string,
    schemaIpcBytes []byte,
    clientID, clientSecret string,
    options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error)
```

```go
func (s *ZerobusSdk) CreateArrowStreamWithHeadersProvider(
    tableName string,
    schemaIpcBytes []byte,
    headersProvider HeadersProvider,
    options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error)
```

```go
func (s *ZerobusSdk) CreateArrowStreamWithFederatedToken(
    tableName string,
    schemaIpcBytes []byte,
    token *FederatedToken,
    options *ArrowStreamConfigurationOptions,
) (*ZerobusArrowStream, error)
```

## Building from Source

This section is for contributors and those who need to build the SDK from source. If you just want to use the SDK, see [Installation](#installation) instead.

### Basic Build

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/go
make build
```

`make build`, `make build-rust`, and `go generate` build the FFI with its `eos` and
`pat-auth` Cargo features and copy the archive into `go/lib/<os>_<arch>/`. That
archive links builds both with and without the `zerobus_pat` build tag. An archive
built with `--features eos` alone still links untagged builds, but a build with
`-tags zerobus_pat` then fails at link time because
`zerobus_sdk_create_stream_with_pat` is undefined. `go generate` checks the archive
for that symbol and rebuilds it if the symbol is missing.

### Build Specific Components

```bash
# Build only Rust FFI
make build-rust

# Build the Go package. This target also builds the Rust FFI first.
make build-go

# Build examples
make examples

# Run tests (Rust, then Go without and with the zerobus_pat build tag)
make test

# Format code
make fmt

# Run linters
make lint
```

### Platform-Specific Build Notes

#### Windows
The build system automatically compiles Rust with the GNU toolchain (`x86_64-pc-windows-gnu`) for compatibility with Go's MinGW-based CGO. This ensures the MSVC and GNU ABIs don't conflict.

#### Linux
Standard GCC toolchain is used. Install build tools with:
```bash
sudo apt-get install build-essential  # Ubuntu/Debian
sudo dnf install gcc                   # Fedora/RHEL
```

#### macOS
Uses the system Clang toolchain. Install with:
```bash
xcode-select --install
```

### Troubleshooting

**Installing Rust**

If you need to install Rust, use the official installer:

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

After installation, restart your terminal or run:
```bash
source $HOME/.cargo/env
```

Verify installation:
```bash
rustc --version
cargo --version
```

**Enabling Rust SDK Logs**

The SDK includes detailed tracing from the underlying Rust core. You can enable these logs to debug issues or understand SDK behavior.

**Set the `RUST_LOG` environment variable before running your Go application:**

```bash
# Show all logs at info level and above
export RUST_LOG=info
go run your_app.go

# Show debug logs (more verbose)
export RUST_LOG=debug

# Show trace logs (very verbose, shows everything)
export RUST_LOG=trace

# Show only Zerobus SDK logs at debug level
export RUST_LOG=databricks_zerobus_ingest_sdk=debug

# Multiple targets with different levels
export RUST_LOG=databricks_zerobus_ingest_sdk=debug,tokio=warn
```

**Example output with `RUST_LOG=debug`:**

```
2026-01-27T13:45:23.456Z DEBUG databricks_zerobus_ingest_sdk: Creating stream for table catalog.schema.table
2026-01-27T13:45:23.567Z DEBUG databricks_zerobus_ingest_sdk: Ingesting record at offset_id=0 record_count=1
2026-01-27T13:45:23.678Z DEBUG databricks_zerobus_ingest_sdk: Record at offset 0 acknowledged
```

**Log Levels:**
- `error` - Only errors
- `warn` - Warnings and errors
- `info` - General information (recommended for production)
- `debug` - Detailed debugging information
- `trace` - Very verbose, includes all internal operations

**Note:** Logs are written to stderr and will appear in your application's error output.

**Common Build Issues**

**"cargo not found"**
- Ensure Rust is installed and `~/.cargo/bin` is in your PATH
- Restart your terminal after installing Rust

**"linker 'cc' not found"** (Linux)
- Install build tools: `sudo apt-get install build-essential`

**"xcrun: error: unable to find utility 'cc'"** (macOS)
- Install Xcode tools: `xcode-select --install`

**"undefined reference to __chkstk"** (Windows)
- Ensure you're using MinGW-w64, not just MinGW
- The SDK automatically builds for the GNU target

## Community and Contributing

This is an open source project. We welcome contributions, feedback, and bug reports.

- **[Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/go/CONTRIBUTING.md)**: Go-specific development setup and workflow.
- **[General Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md)**: Pull request process, commit requirements, and policies.
- **[Changelog](https://github.com/databricks/zerobus-sdk/blob/main/go/CHANGELOG.md)**: See the history of changes in the SDK.
- **[Security Policy](https://github.com/databricks/zerobus-sdk/blob/main/SECURITY.md)**: Read about our security process and how to report vulnerabilities.
- **[Developer Certificate of Origin (DCO)](https://github.com/databricks/zerobus-sdk/blob/main/DCO)**: Understand the agreement for contributions.
- **[Open Source Attributions](https://github.com/databricks/zerobus-sdk/blob/main/go/NOTICE)**: See a list of the open source libraries we use.

## License

This SDK is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full text.

## Requirements

- **Go 1.21+**
- **CGO enabled** (enabled by default)
- **C compiler** (gcc or clang)
- **Databricks** workspace with Zerobus access enabled
- **OAuth 2.0** client credentials (client ID and secret)
- **Unity Catalog** endpoint access
- **TLS** - Uses native OS certificate store

---

For issues, questions, or contributions, please visit the [GitHub repository](https://github.com/databricks/zerobus-sdk).
