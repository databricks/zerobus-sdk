# Zerobus Rust SDK

A high-performance Rust client for streaming data ingestion into Databricks Delta tables using the Zerobus service.

## Table of Contents

- [Overview](#overview)
- [Features](#features)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Repository Structure](#repository-structure)
- [How It Works](#how-it-works)
- [Usage Guide](#usage-guide)
  - [1. Generate Protocol Buffer Schema](#1-generate-protocol-buffer-schema-protocol-buffers-approach-only)
  - [2. Initialize the SDK](#2-initialize-the-sdk)
  - [3. Configure Authentication](#3-configure-authentication)
  - [4. Create a Stream](#4-create-a-stream)
  - [5. Ingest Data](#5-ingest-data)
  - [6. Handle Acknowledgments](#6-handle-acknowledgments)
  - [7. Close the Stream](#7-close-the-stream)
- [Unary Ingestion (sparse traffic)](#unary-ingestion-sparse-traffic)
- [Client-side warnings](#client-side-warnings)
- [Configuration Options](#configuration-options)
- [Proxy Configuration](#proxy-configuration)
- [Error Handling](#error-handling)
- [Examples](#examples)
- [Best Practices](#best-practices)
- [API Reference](#api-reference)
- [Language Bindings](#language-bindings)
- [Building from Source](#building-from-source)
- [Community and Contributing](#community-and-contributing)
- [License](#license)

## Overview

The Zerobus Rust SDK provides a robust, async-first interface for ingesting large volumes of data into Databricks Delta tables. It abstracts the complexity of the Zerobus service and handles authentication, retries, stream recovery, and acknowledgment tracking automatically.

**What is Zerobus?** See the [project overview](https://github.com/databricks/zerobus-sdk/blob/main/README.md#what-is-zerobus) for details on the Zerobus service.

## Features

- **Async/Await Support** - Built on Tokio for efficient concurrent I/O operations
- **Automatic OAuth 2.0 Authentication** - Seamless token management with Unity Catalog
- **Built-in Recovery** - Automatic retry and reconnection for transient failures
- **High Throughput** - Configurable inflight record limits for optimal performance
- **Batch Ingestion** - Ingest multiple records at once with all-or-nothing semantics for maximum throughput
- **Flexible Serialization** - Support for both JSON (simple) and Protocol Buffers (type-safe) data formats
- **Type Safety** - Protocol Buffers ensure schema validation at compile time
- **Schema Generation** - CLI tool to generate protobuf schemas from Unity Catalog tables
- **Flexible Configuration** - Fine-tune timeouts, retries, and recovery behavior
- **Graceful Stream Management** - Proper flushing and acknowledgment tracking
- **Acknowledgment Callbacks** - Receive notifications when records are acknowledged or encounter errors
- **Multiplexed Streams** *(Beta)* - Raise aggregate ingestion throughput when one stream is the bottleneck while the SDK manages sub-stream routing and lifecycles
- **Arrow Flight Ingestion** (opt-in) — Stream Apache Arrow `RecordBatch` data directly to Zerobus using Arrow Flight's gRPC transport. Enable with `features = ["arrow-flight"]`; see [`examples/arrow/`](https://github.com/databricks/zerobus-sdk/tree/main/rust/examples/arrow). Note: the `arrow-flight` feature requires Rust 1.88 (via Arrow 60); default builds are unaffected.
- **Avro Ingestion** *(Beta, opt-in)* — Ingest Avro records on ephemeral streams. Enable with `features = ["avro"]`, select via `.avro(schema_json)`. Build records as `AvroValue` and let the stream encode them against the writer schema (`AvroRecord`), or ingest pre-encoded datums via `AvroBytes`. See [`examples/avro/`](https://github.com/databricks/zerobus-sdk/tree/main/rust/examples/avro). Note: the `avro` feature requires Rust 1.89 (via `apache-avro` 0.23); default builds are unaffected. Feature in development.
- **Personal Access Token Authentication** *(Private Preview, opt-in)* — Authenticate with a Databricks personal access token via `.personal_access_token(token)`. Enable with `features = ["pat-auth"]`; see [Personal access token](#personal-access-token-private-preview-opt-in). Requires server-side enablement; not available for Arrow Flight streams yet; default builds are unaffected.
- **Persistent Streams** *(Beta, opt-in)* — Create a durable stream, save its `stream_id()`, and resume it later from the server's committed offset, even from a new process. Enable with `features = ["eos"]`; see [Persistent Stream](#persistent-stream-beta-opt-in) and [`examples/json/persistent.rs`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/json/persistent.rs). JSON and compiled Protocol Buffers only. Default builds are unaffected.
- **Unary Ingestion** — For sparse traffic, send a batch in one request and get back once it is durable, without opening a stream. Create a client with `unary_client_builder()`; see [Unary Ingestion](#unary-ingestion-sparse-traffic).
- **Zeroparser** *(opt-in)* — Zero-copy, single-pass protobuf parser for runtime-known schemas. Enable with `features = ["zeroparser"]`; see [`sdk/src/zeroparser/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/sdk/src/zeroparser/README.md).

## Installation

Add the SDK to your `Cargo.toml`:

```bash
cargo add databricks-zerobus-ingest-sdk
cargo add async-trait
cargo add prost prost-types
cargo add tokio --features macros,rt-multi-thread
```
**Why these dependencies?**
- **`databricks-zerobus-ingest-sdk`** - The SDK itself
- **`async-trait`** - Required when implementing the async `HeadersProvider` trait
- **`prost`** and **`prost-types`** - Required for encoding your data to Protocol Buffers and loading schema descriptors
- **`tokio`** - Async runtime required for running async functions (the SDK is fully async)

> **What's in the crates.io package?** The published crate contains only the core Zerobus ingestion SDK. Tools for schema generation (`tools/generate_files`) and working examples (`examples/`) are only available in the [GitHub repository](https://github.com/databricks/zerobus-sdk). You'll need to clone the repo to generate protobuf schemas from your Unity Catalog tables.

The default `webpki-version-floor` feature requires `rustls-webpki` 0.103.16 or later and `webpki-roots` 1.0.11 or later, which stop trusting the compromised eMudhra (emSign) CAs. The SDK does not use these crates itself; the feature only raises their minimum versions in your dependency graph. If you set `default-features = false`, add `webpki-version-floor` back to `features` unless you get the eMudhra distrust some other way.

### For Local Development

Clone the repository and use a path dependency:

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd your_project
```

Then in your `Cargo.toml`:

```toml
[dependencies]
databricks-zerobus-ingest-sdk = { path = "../zerobus-sdk/rust/sdk" }
prost = "0.14"
prost-types = "0.14"
tokio = { version = "1.52", features = ["macros", "rt-multi-thread"] }
```

## Quick Start

JSON and Protocol Buffers share one stream API, with two ingestion methods. Avro *(Beta, opt-in)* rides the same stream API. Arrow Flight is a separate columnar API.

**Serialization:**
- **JSON** (Recommended for getting started): Simpler approach using JSON strings, no schema generation required
- **Protocol Buffers** (Recommended for production): Type-safe approach with schema validation at compile time
- **Avro** *(Beta, opt-in)*: Row-oriented encoding against a writer schema. Enable with `features = ["avro"]`; feature in development

**Ingestion Methods:**
- **Single-record** (`ingest_record_offset`): Ingest records one at a time with per-record acknowledgment
- **Batch** (`ingest_records_offset`): Ingest multiple records at once with all-or-nothing semantics for higher throughput

See [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/README.md) for detailed setup instructions and examples for all combinations.

## Repository Structure

```
zerobus_rust_sdk/
├── sdk/                                # Core SDK library
│   ├── src/
│   │   ├── lib.rs                      # Crate root and public re-exports
│   │   ├── sdk.rs                      # Main SDK client implementation
│   │   ├── builder/                    # Builder pattern for SDK initialization
│   │   ├── stream/                     # Ingestion streams by transport
│   │   │   ├── mod.rs                  # Stream module entry point
│   │   │   ├── grpc/                   # Proto/JSON gRPC stream internals
│   │   │   │   ├── mod.rs
│   │   │   │   ├── connection.rs       # Connection setup and management
│   │   │   │   ├── ingest.rs           # Record ingestion path
│   │   │   │   ├── sender.rs           # Outbound request sender
│   │   │   │   ├── receiver.rs         # Inbound response receiver
│   │   │   │   ├── acks.rs             # Acknowledgement tracking
│   │   │   │   ├── callback_handler.rs # Ack/error callback dispatch
│   │   │   │   ├── supervisor.rs       # Stream supervision and reconnect
│   │   │   │   ├── close.rs            # Graceful close handling
│   │   │   │   └── types.rs            # Shared gRPC stream types
│   │   │   └── arrow/                  # Arrow Flight stream (feature: arrow-flight)
│   │   │       ├── mod.rs              # Public stream API and lifecycle
│   │   │       ├── connection.rs       # Flight transport and request encoding
│   │   │       ├── acks.rs             # ACK processing and server rotation
│   │   │       ├── supervisor.rs       # Recovery, replay, and finalization
│   │   │       ├── batch.rs            # Pending batches and IPC helpers
│   │   │       ├── metadata.rs         # Flight request/ack metadata
│   │   │       ├── options.rs          # Arrow Flight stream options
│   │   │       ├── close.rs            # Close coordination and terminal finalization
│   │   │       └── README.md           # Arrow Flight internal architecture
│   │   ├── multiplexed_stream.rs       # Multiplexed stream implementation
│   │   ├── default_token_factory.rs    # OAuth 2.0 token handling
│   │   ├── token_cache.rs              # OAuth token caching
│   │   ├── errors.rs                   # Error types and retryable logic
│   │   ├── headers_provider.rs         # Trait for custom authentication headers
│   │   ├── callbacks.rs                # Ack/error callback traits
│   │   ├── client_warnings.rs          # Client-side warning diagnostics
│   │   ├── record_types.rs             # Record encoding types (JSON, proto, raw)
│   │   ├── schema.rs                   # Unity Catalog → proto/Arrow schema generation
│   │   ├── stream_configuration.rs     # Stream options
│   │   ├── stream_options.rs           # Shared stream configuration
│   │   ├── tls_config.rs               # TLS configuration strategies
│   │   ├── landing_zone.rs             # Inflight record buffer
│   │   ├── offset_generator.rs         # Logical offset tracking
│   │   ├── proxy.rs                    # HTTP proxy support
│   │   └── zeroparser/                 # Descriptor-driven protobuf parser (feature: zeroparser)
│   ├── zerobus_service.proto           # gRPC protocol definition
│   ├── build.rs                        # Build script for protobuf compilation
│   └── Cargo.toml
│
├── ffi/                                # C FFI bindings for other languages
│   ├── src/
│   │   ├── lib.rs                      # FFI entry point and exports
│   │   ├── sdk.rs                      # SDK lifecycle FFI
│   │   ├── stream.rs                   # Stream FFI
│   │   ├── builder.rs                  # Builder FFI
│   │   ├── proto_schema.rs             # Proto schema FFI
│   │   ├── arrow.rs                    # Arrow Flight FFI (feature: arrow-flight)
│   │   ├── common.rs                   # Shared FFI helpers
│   │   └── tests.rs                    # FFI unit tests
│   ├── zerobus.h                       # Generated C header
│   ├── cbindgen.toml                   # Header generation config
│   ├── build.rs                        # Build script for header generation
│   └── Cargo.toml
│
├── jni/                                # JNI bindings for Java SDK
│   ├── src/
│   │   ├── lib.rs                      # JNI entry point
│   │   ├── sdk.rs                      # SDK lifecycle JNI
│   │   ├── stream.rs                   # Stream JNI
│   │   ├── arrow_stream.rs             # Arrow Flight stream JNI (feature: arrow-flight)
│   │   ├── async_bridge.rs             # Async runtime bridge
│   │   ├── callbacks.rs                # Ack/error callback bridge
│   │   ├── class_cache.rs              # Cached JNI class/method handles
│   │   ├── errors.rs                   # Error mapping to Java exceptions
│   │   ├── options.rs                  # Stream/SDK option parsing
│   │   ├── runtime.rs                  # Tokio runtime management
│   │   └── test_helper.rs              # JNI test helpers
│   └── Cargo.toml
│
├── tools/
│   └── generate_files/                 # Schema generation CLI tool (package `tools`)
│       ├── src/
│       │   ├── main.rs                 # CLI entry point
│       │   ├── generate.rs             # Unity Catalog -> Proto conversion
│       │   └── token_factory.rs        # OAuth token factory for the CLI
│       ├── README.md                   # Tool documentation
│       └── Cargo.toml
│
├── examples/
│   ├── README.md                       # Examples documentation
│   ├── json/                           # JSON examples (single Cargo package)
│   │   ├── README.md
│   │   ├── Cargo.toml
│   │   ├── single.rs                   # JSON single-record example
│   │   ├── batch.rs                    # JSON batch ingestion example
│   │   └── unary.rs                    # JSON unary (sparse traffic) example
│   ├── proto/                          # Protocol Buffers examples (single Cargo package)
│   │   ├── README.md
│   │   ├── Cargo.toml
│   │   ├── single.rs                   # Protocol Buffers single-record example
│   │   ├── batch.rs                    # Protocol Buffers batch ingestion example
│   │   └── output/                     # Generated schema files (shared)
│   ├── arrow/                          # Arrow Flight example (feature: arrow-flight)
│   │   ├── README.md
│   │   ├── Cargo.toml
│   │   └── src/main.rs                 # Arrow `RecordBatch` ingestion example
│   └── avro/                           # Avro examples (excluded crate, feature: avro; Beta)
│       ├── README.md
│       ├── Cargo.toml
│       ├── single.rs                   # Avro single-record example
│       └── batch.rs                    # Avro batch ingestion example
│
├── tests/                              # Integration tests crate
│   ├── src/
│   │   ├── rust_tests.rs               # Core SDK test suite
│   │   ├── proxy_tests.rs              # HTTP proxy tests
│   │   ├── arrow_tests.rs              # Arrow Flight test suite
│   │   ├── multiplexed_stream_tests.rs # Multiplexed stream test suite
│   │   ├── unary_tests.rs              # Unary client test suite
│   │   ├── unary_live_tests.rs         # Unary client against a real server
│   │   └── utils.rs                    # Shared test utilities
│   └── Cargo.toml
│
├── test-support/                       # Test-only crate shared by tests/, jni/ and examples/avro
│   ├── src/
│   │   ├── lib.rs                      # Server bindings generated from sdk/zerobus_service.proto
│   │   ├── stream/                     # Shared stream engine (ResponsePolicy seam)
│   │   ├── grpc/                       # Mock Zerobus gRPC server + policies (ephemeral + persistent)
│   │   └── flight/                     # Mock Arrow Flight server + policy (feature: arrow-flight)
│   ├── build.rs
│   └── Cargo.toml
│
├── third_party/
│   └── arrow-flight/                   # Vendored arrow-flight fork (slice-aware batch-split patch)
│       ├── src/                        # Fork sources (encode/decode/client/sql/…)
│       ├── Cargo.toml
│       ├── regen.sh                    # Re-sync script for the vendored fork
│       └── README.md
│
├── Cargo.toml                          # Workspace configuration
└── README.md                           # This file
```

### Key Components

- **`sdk/`** - The main library crate containing all SDK functionality
- **`ffi/`** - C FFI bindings for building language wrappers (Go, C#, C++, etc.)
- **`jni/`** - JNI bindings for the Java SDK
- **`tools/`** - CLI tool for generating Protocol Buffer schemas from Unity Catalog tables
- **`examples/`** - Complete working examples demonstrating SDK usage
- **Workspace** - Root `Cargo.toml` defines a Cargo workspace for unified builds

## How It Works

### JSON / Protocol Buffers Architecture Overview

The following diagram describes the JSON / Protocol Buffers stream (Avro, when enabled,
uses this same stream). Arrow Flight uses a separate Flight request/response exchange and
lifecycle state machine.

```
+-----------------+
|    Your App     |
+-----------------+
        | 1. stream_builder().build()
        v
+-----------------+
|   ZerobusSdk    |
| - Manages TLS   |
| - Creates       |
|   channels      |
+-----------------+
        | 2. Opens bidirectional gRPC stream
        v
+--------------------------------------+
|            ZerobusStream             |
| +----------------------------------+ |
| |           Supervisor             | | Manages lifecycle, recovery
| +----------------------------------+ |
|                  |                   |
|      +-----------+-----------+       |
|      v                       v       |
| +----------+          +----------+   |
| |  Sender  |          | Receiver |   | Parallel tasks
| |  Task    |          |  Task    |   |
| +----------+          +----------+   |
|      ^                       |       |
|      |                       v       |
| +----------------------------------+ |
| |          Landing Zone            | | Inflight buffer
| +----------------------------------+ |
+--------------------------------------+
            | 3. gRPC stream
            v
+-----------------------+
|      Databricks       |
|    Zerobus Service    |
+-----------------------+
```

### JSON / Protocol Buffers Data Flow

1. **Ingestion** - Your app calls `stream.ingest_record_offset(data)` or `stream.ingest_records_offset(batch)`
2. **Buffering** - Records are placed in the landing zone with logical offsets
3. **Sending** - Sender task sends records over gRPC with physical offsets
4. **Acknowledgment** - Receiver task gets server ack; callers wait via `stream.wait_for_offset(offset)`
5. **Recovery** - If connection fails, supervisor reconnects and resends unacked records

### Arrow Flight Lifecycle

Arrow Flight uses a dedicated DoPut request/response exchange:

```text
ingest_batch -> Flight encoder -> DoPut -> ack_up_to_records
```

1. Build the stream with `.arrow(schema).build_arrow()`.
2. Queue application-sized `RecordBatch`es with `ingest_batch()`.
3. Call `flush()` once at a durability boundary.
4. Call `close()` to half-close and drain the active Flight exchange.

Each input `RecordBatch` receives one logical SDK offset even if Flight splits it
into several wire messages. Durability is tracked through the cumulative
`ack_up_to_records` watermark. Arrow Flight does not support `ack_callback`.

Recovery reconnects and replays only unacknowledged batch suffixes. After a failed
`close()`, call `get_unacked_batches()` to inspect the retained work; the returned
set can be empty when every record was already durable.

With `arrow-flight`, the crate re-exports the Arrow crates it is built against:
`databricks_zerobus_ingest_sdk::arrow_array` (array builders and `RecordBatch`),
`arrow_schema` (`Schema`, `Field`, `DataType`) and `arrow_ipc`. For compression, use
`ArrowCompression`; `arrow_ipc::CompressionType` is only for the deprecated
`ipc_compression` setter and option field. The root `ArrowSchema`, `Field`, `DataType`, `TimeUnit` and
`RecordBatch` are the same types as these module paths. Import Arrow types from these
paths and you don't need an Arrow dependency of your own, so an SDK upgrade to a new
Arrow major doesn't make you upgrade Arrow by hand, though a new major can still need
code changes. The re-exports carry only the Arrow crates and features the SDK uses.
Any Arrow crate you depend on yourself (`arrow`, `arrow-array`, `arrow-json`,
`parquet`, ...) must use the SDK's Arrow major, or the compiler reports errors such as
"expected `RecordBatch`, found `RecordBatch`".

#### Telemetry *(Beta)*

Arrow Flight streams do not support `ack_callback`, but you can register a
`StatsExporter` to receive per-batch telemetry:

```rust,ignore
use std::num::NonZeroUsize;
use databricks_zerobus_ingest_sdk::{channel_exporter, StreamStat};

let (exporter, mut stats_rx) = channel_exporter(NonZeroUsize::new(1024).unwrap());
let mut stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .oauth("client-id", "client-secret")
    .arrow(schema)
    .stats_exporter(exporter)
    .build_arrow()
    .await?;

// Drain concurrently: the bounded channel drops events when full. recv() ends
// after all exporter clones are dropped and the queued events are consumed.
let telemetry = tokio::spawn(async move {
    while let Some(stat) = stats_rx.recv().await {
        if let StreamStat::BatchSent { offset, attempt, stats } = stat {
            // stats.approximate_wire_bytes: FlightData payload after IPC or gRPC
            //   compression (excludes transport overhead and schema; does not measure
            //   socket writes)
            // stats.uncompressed_bytes: emitted IPC buffer bytes before compression
            // stats.records: rows in this transmission; offset: the batch's ingest offset
            // attempt: 0 = first send, >0 = retransmit of the unacked suffix after reconnect
            let _ = (offset, attempt, stats);
        }
    }
});

// Ingest in a loop, then flush() once — never wait per batch.
for batch in batches {
    stream.ingest_batch(batch).await?;
}
stream.flush().await?;
stream.close().await?;

// Release the stream's exporter. Drop any retained exporter clones too.
drop(stream);
telemetry.await?;
```

`StreamStat` events:
- `BatchSent { offset, attempt, stats }` — a batch was encoded and yielded to the transport.
  This does not confirm network delivery. `stats` is a `BatchStats`
  with `records`, `approximate_wire_bytes`, and `uncompressed_bytes`. Emitted with the **final data
  frame**, including on retransmission, even if the batch is never acknowledged. Later cancellation
  or drop preserves the event; a transmission canceled before its final frame emits none. `attempt`
  is `0` on the first send and `> 0` on a retransmit after a reconnect. Batches buffered
  during recovery still use `0` on their first send; a replay canceled before its first
  data frame does not advance the count.
- `BatchAcked { offset }` — a batch was durably acknowledged. Pure durability signal;
  byte sizes are on `BatchSent`.
- `Reconnected { reason }` — an automatic reconnect completed setup, queued replay, and
  published its sender. Replay events may precede it. `reason` is
  `ReconnectReason::TransientFailure(err)` (the failure that triggered the successful attempt,
  including an authentication rejection recovered by refreshing credentials) or
  `ReconnectReason::ServerRotation` (a routine server-requested rotation).

Each reported retry counts every frame it emits: the whole batch if no rows were
acknowledged, otherwise only the unacknowledged suffix. Summing `BatchSent` events
gives payload totals for reported completed transmissions. Incomplete transmissions
emit no event. If IPC statistics cannot be read, the SDK logs a warning and omits
that transmission's event; ingestion and attempt counting continue. The first event
can therefore have `attempt > 0`; filtering for `attempt == 0` can miss the batch entirely.
These events do not guarantee an original-batch size sample for every offset.

The [runnable Arrow example](examples/arrow/README.md#telemetry) prints telemetry
concurrently with ingestion and drains remaining events during shutdown.

Implement `StatsExporter` directly for custom routing. Its `record` runs inline on the
stream's IO tasks, which may call it concurrently; keep it lightweight. Unwinding panics
are caught and logged. `channel_exporter` counts events dropped when its channel is full
or closed; `flush()` does not wait for the consumer to process queued telemetry.

Offsets and attempts are scoped to one stream instance; events carry no stream identifier.
`recreate_arrow_stream` shares the exporter but starts offsets and attempts over, without
emitting `Reconnected`. Build with separate exporters if you need to distinguish streams.

`uncompressed_bytes` counts the emitted IPC buffers before compression, including
dictionary buffers when sent. It follows the encoder's treatment of slices and
shared buffers and excludes IPC metadata, alignment padding, and compression
length prefixes. It measures encoded payload, not retained heap memory.

For state ownership, replay, rotation, and concurrency invariants, see the
[Arrow Flight maintainer architecture guide](https://github.com/databricks/zerobus-sdk/blob/main/rust/sdk/src/stream/arrow/README.md).

### Authentication Flow

The SDK uses OAuth 2.0 client credentials flow:

1. SDK constructs authorization request with Unity Catalog privileges
2. Sends request to `{workspace_url}/oidc/v1/token` with client credentials
3. Token includes scoped permissions for the specific table
4. Token is attached to gRPC metadata as Bearer token
5. Tokens are cached per table and reused across connections until they near expiry (see Token Caching below)

### Token Caching

OAuth tokens minted via Unity Catalog have a lifetime chosen by Unity Catalog (currently one hour) that the SDK cannot configure, while a single stream lives at most ~15 minutes. By default the SDK caches the token for each table on the `ZerobusSdk` instance and reuses it across stream creations and recoveries, refreshing it only once it nears the expiry the server reported (so it adapts to whatever lifetime UC returns). This avoids minting a fresh token on every stream and reduces load on the Unity Catalog token endpoint.

Caching applies to the built-in OAuth path (`.oauth(...)`) and to federated authentication (`.federated_auth(...)`). Both share one cache on the `ZerobusSdk` instance, but never share a cached token: each slot is keyed by auth scheme, the token's identity (OAuth client_id, or the federation identity / service principal client_id), and the table, so OAuth and federated tokens (and distinct identities) stay in separate slots. Tokens are shared only across streams created from the same `ZerobusSdk`, so reuse a single SDK instance rather than constructing a new one per stream. A personal access token (`.personal_access_token(...)`, feature `pat-auth`, Private Preview) is sent as given and never cached. Custom `HeadersProvider` implementations manage their own caching.

SDK builder options tune connection and token behavior. Here and in the snippets below,
`server_endpoint` and `workspace_url` hold your Zerobus server endpoint and workspace URL
(see the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)):

```rust
use databricks_zerobus_ingest_sdk::ZerobusSdk;
use std::time::Duration;

let sdk = ZerobusSdk::builder()
    .endpoint(server_endpoint)
    .unity_catalog_url(workspace_url)
    // Refresh a cached token once it is within 10 minutes of expiry (default: 5 minutes).
    .token_refresh_buffer(Duration::from_secs(600))
    // Or disable caching entirely to mint a fresh token per stream.
    // .token_cache_enabled(false)
    .build()?;
# Ok::<(), databricks_zerobus_ingest_sdk::ZerobusError>(())
```

When a proactive refresh fails, the SDK keeps serving the still-valid cached token rather than failing stream creation, including on non-retryable failures such as revoked credentials. The cached token is served until it actually expires, after which the next call mints a fresh one and any failure then surfaces. A proactive refresh is also capped at half the stream's [`recovery_timeout_ms`](#configuration-options), but only when the cached token has more life left than that cap, so a stalled endpoint falls back to the cached token in time. When too little of the token's life remains, the refresh runs unbounded instead, like a cold miss.

### Custom Authentication

For advanced use cases, you can implement the `HeadersProvider` trait to supply your own authentication headers. This is useful for integrating with a different OAuth provider, using a centralized token caching service, or implementing alternative authentication mechanisms. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`.

> **Note:** The SDK uses the headers the provider returns and adds no `authorization` header
> of its own, so return the headers your endpoint needs to authenticate the request, usually
> `authorization`. Headers must pass gRPC metadata validation, and a `-bin` name is decoded
> from its standard base64 value and sent as binary metadata. On gRPC streams (JSON,
> Protobuf, and Avro) the SDK does not add `x-databricks-zerobus-table-name` either, so
> include it when the endpoint needs it, as the built-in providers do for the Databricks
> endpoint. On Arrow Flight streams the SDK sets that header itself and ignores the
> provider's value. The default implementation, `OAuthHeadersProvider`, is the reference for
> the built-in OAuth flow.

**Example:**

```rust
use databricks_zerobus_ingest_sdk::*;
use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;

struct MyCustomAuthProvider;

#[async_trait]
impl HeadersProvider for MyCustomAuthProvider {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>> {
        let mut headers = HashMap::new();
        // Custom logic to fetch and cache a token would go here.
        headers.insert("authorization", "Bearer <your-token>".to_string());
        headers.insert("x-databricks-zerobus-table-name", "<your-table-name>".to_string());
        Ok(headers)
    }
}

async fn example(sdk: ZerobusSdk) -> ZerobusResult<()> {
    let custom_provider = Arc::new(MyCustomAuthProvider {});
    let stream = sdk
        .stream_builder().table("catalog.schema.table")
        .headers_provider(custom_provider)
        .json()
        .build()
        .await?;
    Ok(())
}
```

### OAuth Tokens for Other Clients

`DefaultTokenFactory::get_token_with_expiry` mints the same table-scoped OAuth token the SDK uses for its streams and returns it with its expiry. Use it to authenticate clients of Zerobus' other [API protocols](https://docs.databricks.com/aws/en/ingestion/zerobus-api-protocols), such as REST, OpenTelemetry, MQTT, or Kafka. It doesn't cache: every call mints a new token, so call it from the client's refresh hook. The workspace URL must use `https`, and `schema::SchemaFetchOptions` sets the request timeout (30 seconds by default). Neither `get_token`, `get_token_with_expiry` nor `schema::fetch_uc_read_token` retries: a token endpoint 408 or 429 returns a retryable `TokenTemporarilyUnavailable` (with the server's `Retry-After` hint, capped at 60 s), which you can retry after that wait.

For example, an [rdkafka](https://crates.io/crates/rdkafka) producer writing to Zerobus' [Kafka-compatible endpoint](https://docs.databricks.com/aws/en/ingestion/zerobus-kafka) can authenticate with SASL/OAUTHBEARER:

```rust
use databricks_zerobus_ingest_sdk::schema::SchemaFetchOptions;
use databricks_zerobus_ingest_sdk::DefaultTokenFactory;
use rdkafka::client::{ClientContext, OAuthToken};
use std::time::UNIX_EPOCH;

// ZerobusAuth holds a tokio runtime handle and the get_token arguments. Create the
// producer with it as its context and sasl.mechanism=OAUTHBEARER.
impl ClientContext for ZerobusAuth {
    const ENABLE_REFRESH_OAUTH_TOKEN: bool = true;

    fn generate_oauth_token(&self, _: Option<&str>) -> Result<OAuthToken, Box<dyn std::error::Error>> {
        let token = self.runtime.block_on(DefaultTokenFactory::get_token_with_expiry(
            &self.workspace_url, &self.table_name, &self.client_id, &self.client_secret, &self.workspace_id,
            &SchemaFetchOptions::default(),
        ))?;
        let expires_at = token.expires_at.ok_or("token has no expiry")?;
        Ok(OAuthToken {
            token: token.access_token,
            principal_name: self.client_id.clone(),
            lifetime_ms: expires_at.duration_since(UNIX_EPOCH)?.as_millis() as i64,
        })
    }
}
```

See the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the workspace URL and workspace ID, and the Zerobus Kafka documentation linked above for the rest of the producer setup.

## Usage Guide

The SDK supports these approaches for data serialization:

1. **JSON** - Simpler approach that uses JSON strings. No schema generation required, making it ideal for quick prototyping. See [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/README.md) for a complete example.
2. **Protocol Buffers** - Type-safe approach with schema validation at compile time. Recommended for production use cases. This guide focuses on the Protocol Buffers approach.
3. **Avro** *(Beta, opt-in)* - Encode against a writer schema declared with `.avro(schema_json)`. Enable with `features = ["avro"]`; feature in development. See [Avro Stream](#avro-stream-beta-opt-in).

For JSON-based ingestion, you can skip the schema generation step and directly pass JSON strings to `ingest_record_offset()`.

### 1. Generate Protocol Buffer Schema (Protocol Buffers approach only)

> **Important Note**: The schema generation tool and examples are **only available in the GitHub repository**. The crate published on [crates.io](https://crates.io/crates/databricks-zerobus-ingest-sdk) contains only the core Zerobus ingestion SDK logic. To generate protobuf schemas or see working examples, clone the repository:
>
> ```bash
> git clone https://github.com/databricks/zerobus-sdk.git
> cd zerobus-sdk/rust
> ```

Use the included tool to generate schema files from your Unity Catalog table. Pass your
workspace URL as `--uc-endpoint`; see the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id)
for its format:

```bash
cd tools/generate_files

cargo run -- \
  --uc-endpoint "<your-databricks-workspace-url>" \
  --client-id "your-client-id" \
  --client-secret "your-client-secret" \
  --table "catalog.schema.table" \
  --output-dir "../../output"
```

This generates three files:
- `{table}.proto` - Protocol Buffer schema definition
- `{table}.rs` - Rust structs with serialization code
- `{table}.descriptor` - Binary descriptor for runtime validation

See [`tools/generate_files/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/tools/generate_files/README.md) for supported data types and limitations.

See [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/README.md) for more information on how to get OAuth credentials.

### 2. Initialize the SDK

Create an SDK instance using the builder pattern. See the
[connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id) for the format of the
Zerobus server endpoint and workspace URL on each cloud.

```rust
let sdk = ZerobusSdk::builder()
    .endpoint(server_endpoint)
    .unity_catalog_url(workspace_url)
    .build()?;
```

**Note:** The workspace ID is automatically extracted from the Zerobus endpoint. The `https://` scheme is optional — if omitted, the SDK automatically prepends `https://`.

#### TLS Configuration

By default, the SDK uses `SecureTlsConfig` which enables TLS with the operating system's trusted CA certificates. For testing against a local `http://` server, use `NoTlsConfig` (requires the `testing` feature):

```bash
cargo add databricks-zerobus-ingest-sdk --features testing
```

```rust
use databricks_zerobus_ingest_sdk::{ZerobusSdk, NoTlsConfig};
use std::sync::Arc;

let sdk = ZerobusSdk::builder()
    .endpoint("http://localhost:50051")
    .tls_config(Arc::new(NoTlsConfig))
    .build()?;
```

A `.no_tls()` shorthand on `ZerobusSdkBuilder` is also available behind the `testing` feature and is equivalent to the snippet above. Paired with `StreamBuilder::no_auth()` (also `testing`-gated, uses `NoAuthHeadersProvider`), it covers local testing against an unauthenticated plaintext server.

For custom certificate handling, describe the TLS setup with `TlsSettings`. A `TlsSettings` value implements `TlsConfig`, so you can pass it to the builder directly. The SDK trusts the operating system's CA certificates by default. You can add CA certificates, set a client identity for mutual TLS, and override the domain name:

```rust
use databricks_zerobus_ingest_sdk::{TlsSettings, ZerobusSdk};
use std::sync::Arc;

let tls = TlsSettings::new()
    .with_ca_certificate_pem(std::fs::read("private-ca.pem")?)
    .with_client_identity_pem(std::fs::read("client.pem")?, std::fs::read("client.key")?);

let sdk = ZerobusSdk::builder()
    .endpoint(server_endpoint)
    .unity_catalog_url(workspace_url)
    .tls_config(Arc::new(tls))
    .build()?;
```

Call `without_native_roots()` to trust only the CA certificates that you add. You must add at least one PEM certificate. The SDK ignores a CA entry that holds no certificate, such as a private key file, and fails when no usable CA certificate is left. Use `with_domain_name(...)` to check the server certificate against a different domain name. The value is a DNS name or an IP address, without a scheme or port; anything else gives a non-retryable `ZerobusError::InvalidArgument` when a stream is opened.

If the SDK cannot use a CA certificate or a client identity that you pass as PEM data, it returns `ZerobusError::InvalidArgument` with the reason. This error is not retryable, so recovery does not retry a configuration mistake.

To pick up certificates that rotate on disk, pass file paths instead of PEM data:

```rust
let tls = TlsSettings::new()
    .without_native_roots()
    .with_ca_certificate_file("/etc/zerobus/ca.pem")
    .with_client_identity_files("/etc/zerobus/tls.crt", "/etc/zerobus/tls.key");
```

The SDK reads the files each time it opens a channel, and before it reuses a gRPC channel. When the files changed, it opens a new channel, so replaced files take effect without a restart:

- A gRPC stream gets its channel when it is created and before each recovery attempt. This holds for a dedicated channel per stream (the `connection_per_stream` default) and for a shared channel. A stream that doesn't reconnect keeps its connection, because certificates are only checked when a connection is set up.
- An Arrow Flight stream opens a channel on every connection and reconnection.
- A unary client gets its channel before each call attempt, so the next call after a rotation uses the new files.

If the SDK can't read or use the files before it reuses a gRPC channel, it keeps the channel it has and logs a warning.

Replace the certificate and the key together: write both into a new directory, then switch a symbolic link to that directory, as Kubernetes secret volumes do. The SDK reads the certificate again after the key, and reads the pair again if the certificate changed in between. Use absolute paths, because the SDK resolves a relative path when it opens the channel.

A path that is missing, unreadable, not a regular file, or larger than 1 MiB gives a non-retryable `ZerobusError::InvalidArgument` with the path. Content read from a file that the SDK can't use, such as a file with no certificate or a certificate that doesn't match the key, gives a retryable `ZerobusError::ChannelCreationError`, because a rotation may be in progress. When the settings mix files and PEM data and the SDK can't tell which input it can't use, the error is retryable.

For certificates from another source, implement the `TlsConfig` trait. The SDK calls `tls_settings()` every time it opens a channel and before it reuses a gRPC channel, and opens a new channel when the settings changed. An implementation can return different settings on each call. Because the SDK calls it before every new stream, every recovery attempt, and every unary call attempt, `tls_settings()` should return quickly and not block, for example on a network call. Cache settings that are slow to produce.

A `TlsConfig` describes TLS only. It cannot change other settings of the gRPC endpoint, such as timeouts.

### 3. Configure Authentication

The SDK handles authentication automatically. You just need to provide:
- **Client ID** - Your OAuth client ID
- **Client Secret** - Your OAuth client secret
- **Workspace URL** - Passed to the SDK builder
- **Table Name** - Included in table properties

```rust
let client_id = "your-client-id".to_string();
let client_secret = "your-client-secret".to_string();
```

See [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/README.md) for more information on how to get these credentials.

#### External-IdP federation (e.g. Entra ID)

To authenticate with an external identity provider instead of a Databricks
OAuth secret, use the `federated_auth` builder method. You provide an
[`IdpTokenSupplier`] callback that returns the current external IdP token; the
SDK exchanges it for a Zerobus-scoped Databricks token (RFC 8693 token
exchange) and caches and refreshes it, exactly like the OAuth path.

```rust,ignore
use std::sync::Arc;

// Account-level federation: no Databricks service principal. The identity is
// synced into Databricks via Automatic Identity Management (SCIM). Pass `None`
// for the client_id. The shared token cache is partitioned by the supplier's
// identity, so if you drive multiple account-level identities from one SDK
// instance, give each its own supplier (clone one supplier to share its token).
let supplier =
    IdpTokenSupplier::new(Arc::new(|| Box::pin(async { get_idp_token().await })));
let stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .federated_auth(supplier.clone(), None)
    .json()
    .build()
    .await?;

// Workload identity federation: a Databricks service principal with a client_id
// and no secret, with a federation policy attached. The cache keys by the
// service principal client_id.
let stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .federated_auth(
        IdpTokenSupplier::new(Arc::new(|| Box::pin(async { get_idp_token().await }))),
        Some("<sp-client-id>".to_string()),
    )
    .json()
    .build()
    .await?;
```

The existing `.oauth(...)` and `.headers_provider(...)` paths are unchanged.

#### Personal access token (Private Preview, opt-in)

*(Requires `features = ["pat-auth"]`. Private Preview: PAT authentication for Zerobus requires server-side enablement.)*

```bash
cargo add databricks-zerobus-ingest-sdk --features pat-auth
```

To authenticate with a Databricks personal access token (PAT), use the
`personal_access_token` builder method. Create the PAT with the `zerobus` API scope in
the workspace that the Zerobus endpoint belongs to. The SDK sends it as a bearer token
when it creates or recovers a stream, or makes a unary call. It does not exchange,
cache, or refresh the token, so this mode does not need `unity_catalog_url`. Once the
token expires or is revoked, creating or recovering a stream, or a unary call, fails
with a non-retryable authentication error. That failure is immediate: the one-shot
credential-refresh retry that OAuth gets at stream creation or on a unary call is
skipped, because a PAT cannot be refreshed. Arrow Flight streams do not support PAT
authentication yet: `build_arrow()` rejects a PAT with `ZerobusError::InvalidArgument`
before connecting, so use OAuth, federated authentication, or a custom headers
provider for them.

```rust,ignore
let token = std::env::var("DATABRICKS_TOKEN").expect("DATABRICKS_TOKEN must be set");
let mut stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .personal_access_token(token)
    .json()
    .build()
    .await?;

for record in records {
    stream.ingest_record_offset(record).await?; // queue only — do NOT wait here
}
stream.flush().await?; // wait once for all pending acknowledgments
```

An empty or whitespace-only token is rejected with `ZerobusError::InvalidArgument`
before connecting. The SDK does not trim the token. Of `.oauth(...)`,
`.federated_auth(...)`, `.personal_access_token(...)`, and `.headers_provider(...)`, the
last call wins. The token never appears in `Debug` output. `PersistentStreamBuilder` has
the same method (with the `eos` feature too), and `PatHeadersProvider` is available for use
with `.headers_provider(...)`. Arrow Flight streams do not accept a PAT passed that way
either; the `build_arrow()` check covers only `.personal_access_token(...)`.

`UnaryClientBuilder` has the same method too. A unary call whose token is rejected fails at
once, without the one-shot credential-refresh retry.

### 4. Create a Stream

Use the `stream_builder()` API to create a stream:

#### JSON Stream

```rust
let mut stream = sdk
    .stream_builder().table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .json()
    .max_inflight_requests(10_000)
    .recovery_timeout_ms(15_000)
    .recovery_backoff_ms(2_000)
    .recovery_retries(4)
    .build()
    .await?;
```

#### Protocol Buffers Stream

```rust
use std::fs;
use prost::Message;
use prost_types::{FileDescriptorSet, DescriptorProto};

// Load descriptor from generated files
fn load_descriptor(path: &str, file: &str, msg: &str) -> DescriptorProto {
    let bytes = fs::read(path).expect("Failed to read descriptor");
    let file_set = FileDescriptorSet::decode(bytes.as_ref()).unwrap();

    let file_desc = file_set.file.into_iter()
        .find(|f| f.name.as_deref() == Some(file))
        .unwrap();

    file_desc.message_type.into_iter()
        .find(|m| m.name.as_deref() == Some(msg))
        .unwrap()
}

let descriptor_proto = load_descriptor(
    "output/orders.descriptor",
    "orders.proto",
    "table_Orders",
);

let mut stream = sdk
    .stream_builder().table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .compiled_proto(descriptor_proto)
    .max_inflight_requests(10_000)
    .recovery_timeout_ms(15_000)
    .recovery_backoff_ms(2_000)
    .recovery_retries(4)
    .build()
    .await?;
```

#### Dynamic Protobuf Stream

When the table's schema is known only at runtime — for example a descriptor fetched from Unity Catalog or built in code with `schema::descriptor_from_uc_columns` — there is no compiled `prost::Message` type. Resolve the descriptor with `message_descriptor`, pass it to `.dynamic_proto(descriptor)`, and fill records field-by-field with `DynamicRecord`:

```rust
use databricks_zerobus_ingest_sdk::{message_descriptor, ProtoBytes};
use databricks_zerobus_ingest_sdk::schema::{descriptor_from_uc_columns, UcColumn};

// Build the descriptor at runtime (a column's proto field number is `position + 1`).
let columns = vec![
    UcColumn::new("id", "BIGINT").with_nullable(false).with_position(0),
    UcColumn::new("customer_name", "STRING").with_position(1),
];
let descriptor_proto = descriptor_from_uc_columns(&columns, "table_Orders")?;
let descriptor = message_descriptor(&descriptor_proto)?;

let mut stream = sdk
    .stream_builder().table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .dynamic_proto(descriptor)
    .build()
    .await?;

// Fill records field-by-field; `set()` validates the field name and type (the
// value must match the field's proto type, e.g. a BIGINT column takes an i64).
// `encode()` then checks proto2 required fields before producing the bytes.
for i in 0..100_000i64 {
    let mut record = stream.new_record()?; // bound to the stream's schema
    record.set("id", i)?.set("customer_name", "Alice Smith")?;
    let _offset = stream.ingest_record_offset(ProtoBytes(record.encode()?)).await?; // queue only — do NOT wait here
}
stream.flush().await?; // wait once for all pending acknowledgments
```

`.dynamic_proto()` takes a resolved `MessageDescriptor`. Get one from `message_descriptor(&proto)` or build it against your own `prost_reflect::DescriptorPool`.

To resolve the schema at runtime from Unity Catalog instead of hand-building columns, fetch it with `schema::fetch_uc_table_schema` and feed the result into `descriptor_from_uc_schema`:

```rust
use databricks_zerobus_ingest_sdk::message_descriptor;
use databricks_zerobus_ingest_sdk::schema::{
    descriptor_from_uc_schema, fetch_uc_read_token, fetch_uc_table_schema, SchemaFetchOptions,
};

let table = "catalog.schema.orders";
let options = SchemaFetchOptions::default(); // 30-second timeout per request
let token = fetch_uc_read_token(workspace_url, table, client_id, client_secret, &options).await?;
let schema = fetch_uc_table_schema(workspace_url, table, &token, &options).await?;
let descriptor = message_descriptor(&descriptor_from_uc_schema(&schema)?)?;
```

The token needs permission to read the table's metadata (`USE CATALOG`, `USE SCHEMA`, and `SELECT`). The token a stream authenticates with is scoped to Zerobus writes and is rejected, so `fetch_uc_read_token` mints one from your client credentials that can only read this table; any other token with those privileges works too. The workspace URL must use `https`. The same `UcTableSchema` also drives `arrow_schema_from_uc_schema` for Arrow Flight streams. See the `proto_dynamic_uc_schema` example.

On the wire this is identical to `.compiled_proto(...)`; the difference is that records are built dynamically rather than from a generated struct. See the [`dynamic_proto`](https://docs.rs/databricks-zerobus-ingest-sdk/latest/databricks_zerobus_ingest_sdk/dynamic_proto/) module and the `proto_dynamic_single` example for details.

#### Multiplexed gRPC Stream

When you need more throughput than one gRPC stream can provide and do not
require global ordering, select multiplexed mode after configuring an ordinary
builder. The SDK opens all requested sub-streams, routes records round-robin,
and manages recovery, flush, and close:

> **JSON streams:** First migrate to compiled Protocol Buffers and measure
> throughput again before considering multiplexing.

```rust
let mut stream = sdk
    .stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .compiled_proto(descriptor_proto)
    .max_inflight_requests(10_000)
    .multiplexed(4)
    .build()
    .await?;

for record in records {
    let _message_id = stream.ingest_record(record).await?;
}
stream.flush().await?;
stream.close().await?;
```

The stream count must be between 1 and 64. JSON, compiled protobuf, dynamic
protobuf, and Avro (with the `avro` feature) are supported by `build()`.
Arrow Flight uses `build_arrow()` as shown below. For maximum protobuf encoding throughput,
prefer compiled protobuf—multiplexing addresses stream/network bottlenecks,
not the reflection cost of constructing dynamic records.

`max_inflight_requests` is a mux-wide memory and backpressure budget, not a
per-sub-stream limit. Each sub-stream receives
`max_inflight_requests / stream_count` capacity using integer division, and any
remainder is unused. The budget must be at least the stream count.

Each ingest returns a `MessageId` containing the selected sub-stream index and
its local offset. Per-sub-stream ordering is preserved, but records,
`MessageId`s, acknowledgments, and recovered unacknowledged records have no
global order. A `MessageId` must only be used with the mux that created it.

Retryable failures follow each sub-stream's configured recovery policy. If one
sub-stream reaches a terminal failure observed by a mux operation, the mux is
poisoned and stops accepting records. Healthy lanes remain active until
explicit close or drop. `flush()` waits for every lane's flush attempt;
`close()` flushes once and then closes all lanes concurrently. `get_unacked_records()`
and `get_unacked_batches()` aggregate recoverable records across streams but
do not reconstruct submission order. There is no multiplexed recreation API.

Use `multiplexed_ack_callback` with `AckCallback<MessageId>` for mux
acknowledgments; ordinary `ack_callback` is rejected. One callback object is
shared across the sub-stream callback workers, which may invoke it concurrently
and without global ordering.

Setters can be called in any order. The builder validates at `build()` time that both authentication and format have been configured.

#### Multiplexed Arrow Flight Stream

With the `arrow-flight` feature, configure Arrow before selecting mux mode:

```rust,ignore
let mut stream = sdk.stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .arrow(schema)
    .max_inflight_batches(100) // Mux-wide: 25 pending batches per lane.
    .multiplexed(4)
    .build_arrow()
    .await?;

for batch in batches {
    stream.ingest_batch(batch).await?;
}
stream.flush().await?;
stream.close().await?;
```

`MultiplexedArrowStream` routes whole `RecordBatch` values round-robin. It also
accepts one batch encoded as Arrow IPC via `ingest_ipc_batch()`. Both return a
`MessageId` containing the lane and its local batch offset. There is no global
ordering. A selected lane waits up to 30 seconds for capacity; a capacity timeout
leaves the mux usable. `max_inflight_batches / stream_count` bounds pending
batches on each lane, with any remainder unused. The budget must cover all lanes. The
`max_inflight_batches` maximum applies to each lane's share.

Retryable failures recover within the affected lane. An observed terminal lane
failure poisons new ingestion, while `wait_for_message_id()` remains lane-specific
and `flush()` still waits for every lane's flush attempt. A stored terminal error
takes precedence. `close()` closes lanes concurrently using Arrow's existing
supervisor, preserving each lane's flush deadline and interrupting active recovery.
A cancelled close can be resumed. An existing mux failure takes precedence;
otherwise the first observed lane-close error is returned and later errors are logged.
`get_unacked_batches()` closes first and returns
an idempotent snapshot, slicing partially acknowledged batches to their remaining
rows. Results are grouped by lane, without global submission order.

Construction opens all lanes concurrently with the same bounded startup jitter
and atomic cleanup as the gRPC mux. Arrow mux streams reject both callback
setters and `stats_exporter`. See the runnable
[`arrow_multiplexed`](examples/arrow/multiplexed.rs) example.

#### Avro Stream (Beta, opt-in)

*(Requires `features = ["avro"]`; ephemeral streams only, feature in development.)*

Declare the Avro writer schema (JSON) with `.avro(schema)`, then ingest either an
`AvroRecord` the stream encodes against that schema, or a pre-encoded `AvroBytes`:

```rust,ignore
use databricks_zerobus_ingest_sdk::{AvroRecord, AvroValue};

let mut stream = sdk
    .stream_builder().table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .avro(schema_json)
    .build()
    .await?;

let record = AvroValue::Record(vec![
    ("id".to_string(), AvroValue::Long(1)),
    ("customer_name".to_string(), AvroValue::String("Alice".to_string())),
]);
stream.ingest_record_offset(AvroRecord(record)).await?; // queue only — do NOT wait here
stream.flush().await?; // wait once for all pending acknowledgments
```

`AvroValue` is `apache_avro`'s value type (re-exported), so it can represent any Avro
type — unions, `fixed`, `decimal`, and logical types included. Pass a `decimal` field's
unscaled value as `AvroValue::Decimal` or `AvroValue::Bytes` (minimal-width two's-complement
bytes are accepted). On a plain or nullable `decimal` field a string is rejected, because the
Avro library would otherwise store its code points as the unscaled integer and silently corrupt
the value; in a union with more than one non-null branch the value is left to the library. See
[`examples/avro/`](https://github.com/databricks/zerobus-sdk/tree/main/rust/examples/avro).
Avro can also be multiplexed by calling `.multiplexed(n)` after `.avro(schema)`;
all managed sub-streams use the same writer schema. See the
[`avro_multiplexed`](examples/avro/multiplexed.rs) example.

#### Persistent Stream (Beta, opt-in)

*(Requires `features = ["eos"]`. Beta: the API can change in a minor release. JSON and compiled Protocol Buffers only.)*

A persistent stream has a durable identity on the server. Create one with `persistent_stream_builder()`
and save its `stream_id()`:

```rust,ignore
let mut stream = sdk
    .persistent_stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .json()
    .build()
    .await?;

let stream_id = stream.stream_id().unwrap().to_string(); // save this ID to resume later

for record in records {
    stream.ingest_record_offset(record).await?; // queue only — do NOT wait here
}
stream.flush().await?; // wait once for all pending acknowledgments
```

To continue in a later process, call `resume()` with the saved ID. Use the same table and record format:

```rust,ignore
let mut stream = sdk
    .persistent_stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .json()
    .resume(stream_id)
    .await?;
```

How offsets and resume work:

- Each `ingest_record_offset()` call uses one offset. Each `ingest_records_offset()` call also uses one offset for the whole batch.
- `resume_watermark()` returns the offset the server had committed when the stream opened. It returns `None` for a new stream, or `seed - 1` for one created with `offset_id_seed(seed)` above 0. The value is a snapshot. It does not change as acknowledgments arrive.
- A resumed stream numbers new records from `resume_watermark() + 1`.
- A new stream numbers records from 0. To start at another offset, call `offset_id_seed(n)` before `build()`, so the offsets can match a numbering your source already has without gaps. `n` must be from 0 to 2^62, and `resume()` rejects it. A server without seed support ignores a seed above 0, and the stream then fails on its first record. See [`examples/json/persistent.rs`](examples/json/persistent.rs) (`ZEROBUS_OFFSET_ID_SEED`).
- The stream does not keep records across a restart. After a restart, replay records from your own source, starting above the watermark. If you ingest a record that the server already committed, the server writes it as a new row.
- Inside one process, the SDK recovers from transient failures on its own. It reconnects with the same `stream_id` and resends only the records that the server has not committed.
- `close()` flushes pending records and ends the connection. The stream stays available, and you can resume it later. If the stream already failed while records were unacknowledged, `close()` returns that failure, so you know to resume and replay.
- `PersistentStream` does not provide `get_unacked_records()`. Use the watermark and your own source to replay.

Arrow Flight, Avro, dynamic Protocol Buffers, multiplexing, and federated authentication are not available on persistent streams.
See [`examples/json/persistent.rs`](examples/json/persistent.rs) for a complete create-and-resume program.

### 5. Ingest Data

The SDK provides flexible ways to ingest data with different levels of abstraction:

| Wrapper | Format | Description |
|---------|--------|-------------|
| `ProtoMessage<T>` | Proto | Auto-encoding: pass structs, SDK handles encoding |
| `ProtoBytes` | Proto | Pre-encoded: pass bytes with explicit wrapper |
| `Vec<u8>` | Proto | Backward-compatible: raw bytes without wrapper |
| `ProtoBytes(record.encode()?)` | Proto | Dynamic: build fields at runtime against a descriptor, then encode ([`dynamic_proto`](#dynamic-protobuf-stream)) |
| `JsonValue<T>` | JSON | Auto-serializing: pass structs, SDK handles JSON conversion |
| `JsonString` | JSON | Pre-serialized: pass JSON strings with explicit wrapper |
| `String` | JSON | Backward-compatible: raw strings without wrapper |
| `AvroRecord` | Avro | Object: pass an `AvroValue`, SDK encodes it against the writer schema (feature: `avro`, Beta) |
| `AvroBytes` | Avro | Pre-encoded: pass a raw Avro datum with explicit wrapper (feature: `avro`, Beta) |

> **How acknowledgment works:** `ingest_record_offset()` returns as soon as the record is **queued**; the SDK sends it and tracks its acknowledgment in the background. To confirm records are durably committed, call `flush()` — it returns once everything queued so far is acknowledged. The returned `OffsetId` is a handle you can also wait on individually with `wait_for_offset()` when a specific record must be confirmed before continuing. Avoid calling `wait_for_offset()` after *every* record in a loop, though: that waits out a full round-trip before sending the next record and limits throughput to one record per round-trip.

#### Recommended: high-throughput ingestion

Ingest in a loop, then `flush()` to confirm all pending acknowledgments. For long-running streams, `flush()` periodically to bound memory:

```rust
use databricks_zerobus_ingest_sdk::ProtoMessage;

for i in 0..100_000 {
    let record = YourMessage { id: Some(i), /* ... */ };
    // Returns immediately once queued; flush() below confirms the batch.
    let _offset = stream.ingest_record_offset(ProtoMessage(record)).await?;

    // Periodically flush to bound memory on long-running streams.
    if (i + 1) % 10_000 == 0 {
        stream.flush().await?;
    }
}
stream.flush().await?; // Wait once for every pending acknowledgment.
```

#### Batch Ingestion

For records you already have grouped, send them as one batch with all-or-nothing semantics. This is the most efficient option in hot paths — it amortizes per-call overhead:

```rust
use databricks_zerobus_ingest_sdk::ProtoMessage;

let records: Vec<ProtoMessage<YourMessage>> = vec![
    ProtoMessage(YourMessage { id: Some(1), /* ... */ }),
    ProtoMessage(YourMessage { id: Some(2), /* ... */ }),
    ProtoMessage(YourMessage { id: Some(3), /* ... */ }),
];

// Returns Some(offset) for non-empty batches, None for empty batches.
// Queue many batches this way; flush() once when done.
let _offset = stream.ingest_records_offset(records).await?;
stream.flush().await?;
```

#### Per-record confirmation

When a specific record must be confirmed as durably committed before you continue — e.g. low-volume control messages — wait on its returned offset. This is the right tool for that case; for high-volume ingestion, prefer the loop-then-`flush()` pattern above, since waiting on each record limits throughput to one round-trip per record.

```rust
use databricks_zerobus_ingest_sdk::ProtoMessage;

let record = YourMessage { id: Some(1), name: Some("Alice".to_string()) };
let offset = stream.ingest_record_offset(ProtoMessage(record)).await?;
stream.wait_for_offset(offset).await?; // OK for one-off / low-volume records.
```

See [`examples/`](https://github.com/databricks/zerobus-sdk/tree/main/rust/examples) for complete working examples with all wrapper types, serialization formats, and ingestion patterns.

### 6. Handle Acknowledgments

The recommended `ingest_record_offset()` and `ingest_records_offset()` methods return offsets directly (after queuing):
- `ingest_record_offset()` returns `OffsetId` (the logical offset)
- `ingest_records_offset()` returns `Option<OffsetId>` (None if the batch is empty)

```rust
// Preferred: ingest without waiting, then confirm everything at once.
for i in 0..1000 {
    // Returns the offset as soon as the record is queued; does NOT block on the ack.
    let _offset = stream.ingest_record_offset(record).await?;
}
stream.flush().await?; // Waits for all pending acknowledgments in one shot.

// Batches return Option<OffsetId> (None if the batch is empty). Queue them the
// same way — keep ingesting, and flush() once when you're done.
let batch = vec![data1, data2, data3];
let _offset = stream.ingest_records_offset(batch).await?;
stream.flush().await?;

// Low volume only: wait on a single returned offset when you must confirm that
// specific record is committed before continuing. Never do this inside a hot loop.
let offset_id = stream.ingest_record_offset(data).await?;
stream.wait_for_offset(offset_id).await?;
println!("Record committed at offset: {}", offset_id);
```

#### Using Acknowledgment Callbacks

For scenarios where you need to track acknowledgments without explicitly waiting (e.g., for metrics or logging), you can use callbacks:

```rust
use databricks_zerobus_ingest_sdk::{AckCallback, OffsetId};
use std::sync::Arc;

// Define a callback that implements the AckCallback trait
struct MyCallback;

impl AckCallback for MyCallback {
    fn on_ack(&self, offset_id: OffsetId) {
        // Called when a record is acknowledged
        println!("✓ Acknowledged offset: {}", offset_id);
    }

    fn on_error(&self, offset_id: OffsetId, error_message: &str) {
        // Called when a record encounters an error
        eprintln!("✗ Error for offset {}: {}", offset_id, error_message);
    }
}

// Configure stream with callback
let mut stream = sdk
    .stream_builder().table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .compiled_proto(descriptor_proto)
    .max_inflight_requests(10_000)
    .ack_callback(Arc::new(MyCallback))
    .build()
    .await?;

for i in 0..1000 {
    let record = YourMessage { id: Some(i), /* ... */ };
    stream.ingest_record_offset(ProtoMessage(record)).await?;
    // Callback fires when this record is acknowledged
}

stream.flush().await?;
```

**Important:** Callbacks run synchronously in a dedicated callback handler task. Keep them lightweight (simple logging, metrics increment) to avoid callback backlog. For heavy work like database writes or network calls, send data to a channel for processing in a separate task:

```rust
use tokio::sync::mpsc;

struct ChannelCallback {
    tx: mpsc::UnboundedSender<OffsetId>,
}

impl AckCallback for ChannelCallback {
    fn on_ack(&self, offset_id: OffsetId) {
        // Lightweight: just send to channel
        let _ = self.tx.send(offset_id);
    }

    fn on_error(&self, offset_id: OffsetId, error_message: &str) {
        eprintln!("Error: {}", error_message);
    }
}

let (tx, mut rx) = mpsc::unbounded_channel();
let callback = Arc::new(ChannelCallback { tx });

// Heavy processing in separate task
tokio::spawn(async move {
    while let Some(offset) = rx.recv().await {
        // Heavy work here (database writes, API calls, etc.)
        write_to_database(offset).await;
    }
});
```

### 7. Close the Stream

Always close streams to ensure data is flushed:

```rust
// Close gracefully (flushes automatically)
stream.close().await?;
```

If the stream fails, retrieve unacknowledged records:

```rust
match stream.close().await {
    Err(_) => {
        // Option 1: Get individual records (flattened)
        let unacked = stream.get_unacked_records().await?;
        let total_records = unacked.count();
        println!("Failed to ack {} records", total_records);

        // Option 2: Get records grouped by batch (preserves batch structure)
        let unacked_batches = stream.get_unacked_batches().await?;
        let total_records: usize = unacked_batches.iter().map(|batch| batch.get_record_count()).sum();
        println!("Failed to ack {} records in {} batches", total_records, unacked_batches.len());

        // Retry with a new stream
    }
    Ok(_) => println!("Stream closed successfully"),
}
```

Multiplexed streams use `multiplexed_ack_callback` with
`AckCallback<MessageId>`. Different sub-stream workers may call it concurrently,
so implementations must be thread-safe and must not rely on global ordering. See the complete
[`proto_compiled_multiplexed`](examples/proto/compiled/multiplexed.rs) example.

## Stream Statistics

`stats()` returns a point-in-time snapshot of a stream's counters. It reads atomics and does not wait on the stream's tasks.

```rust
let stats = stream.stats();
println!("in flight: {} records", stats.records_in_flight);
println!("last acked offset: {:?}", stats.last_acked_offset);
println!("reconnects: {}", stats.reconnects);
if let Some(err) = &stats.last_error {
    println!("last error ({}): {}", if err.is_retryable { "retryable" } else { "terminal" }, err.message);
    println!("status code: {:?}, server retry delay: {:?}", err.grpc_code(), err.retry_delay());
}
```

- `records_in_flight` counts records accepted by ingest and not yet acknowledged. It counts records, not batches, and counting starts when a batch is admitted, not when it reaches the wire. A record whose ingest call returned an error is not counted, unless its batch was already retained for replay or terminal handling. Records retained after a terminal failure, or left unacknowledged at close, stay counted. A partially acknowledged Arrow batch counts only its unacknowledged rows.
- `last_acked_offset` is the offset of the most recent batch the server fully acknowledged. It is `None` until the first acknowledgment and never decreases.
- `reconnects` counts automatic recoveries that completed successfully. The initial stream creation is not counted.
- `last_error` is the most recent error the stream recorded, including errors that were recovered from. It is kept after a successful recovery. A failure can be recorded more than once, for example by the receiver and the supervisor, so its timestamp is the latest recording. Once a failure ends the stream, `last_error` keeps that terminal cause, and errors reported after it are not recorded. `last_error.error` holds the typed `ZerobusError`; `message` is its display text, so match on `error` rather than parsing `message`.

  A server close or error status is recorded, including one with OK status, a rotation while recovery is off, and an error status the server ends the stream with during `close()`. These are not recorded:

  - The end of a graceful gRPC rotation (a close signal followed by end of stream) while recovery is on.
  - A graceful Arrow rotation that recovery handles.
  - The rotation error returned when the caller closes during an Arrow rotation. A server status or other failure the rotation read before the close is still recorded.
  - A gRPC rotation (a close signal followed by end of stream) that the teardown drain reads after the caller's `close()` has ended the stream, whether or not recovery is on.
  - An end of stream after the caller's `close()` half-closed the request with every record acknowledged, since it can't be told apart from the answer to the close. One that arrives before the half-close is recorded.
  - A `close()` whose flush runs out of `flush_timeout_ms`, on either transport, since the deadline is the caller's and not a stream error. An error status, or an end of stream without a close signal, that the server then sends while records are still unacknowledged is recorded.
- `last_error.grpc_code()` returns the gRPC status code of the error as a `GrpcCode`, and `last_error.retry_delay()` returns the delay the server sent in a `RetryInfo` detail. Both return `None` for an error whose variant keeps no gRPC status, such as a local validation error, and `retry_delay()` also returns `None` when the server sent no delay. The delay is the server's hint. It does not authorize a retry and does not report how long the SDK waited: the SDK honors it only for `ResourceExhausted`, and its configured backoff and jitter can make the actual wait longer. `ZerobusError::grpc_status()` and `GrpcStatus::retry_delay()` give the same values for any error you hold.
- When a server `InvalidArgument` status ends a gRPC stream, the terminal error that `flush()` and `wait_for_offset()` return is `ZerobusError::InvalidArgument` with the message, but `last_error.error` is the original `StreamClosedError`, so `grpc_code()` and `retry_delay()` still work. A schema rejection that ends an Arrow reconnect is returned and recorded as `ZerobusError::InvalidSchema`, which keeps no gRPC status.
- A gRPC reconnect that fails to open and is retried is not recorded when a later attempt succeeds; a successful gRPC recovery leaves the previous `last_error` unchanged, including when it was `None`. Arrow records the failed attempt that triggers the next retry.

`stats_reader()` returns a cloneable `StreamStatsReader` that reads the same counters without borrowing the stream. Use it when the stream is held behind a lock or owned by another component.

The snapshot is not atomic across fields. A snapshot taken during concurrent ingest or acknowledgment can mix values from slightly different moments. Multiplexed streams (`MultiplexedStream`, `MultiplexedArrowStream`) do not expose statistics.

## Unary Ingestion (sparse traffic)

A unary client sends each batch in one `InsertRecords` request and returns once the batch is durable. It opens no stream, so there is nothing to flush or close.

**Choose by traffic pattern:**

- **Use a stream** when records arrive continuously or at high volume. A stream keeps many records in flight, so its throughput does not depend on the round-trip time. This is the right default.
- **Use a unary client** only for sparse traffic, such as a few batches per minute, where keeping a stream open is not worth it. Each call waits for the server, so a loop of unary calls sends one batch per round trip.
- Never send one record per unary call in a loop. Collect the records you have and send them in one `ingest_records()` call.

```rust,ignore
let client = sdk
    .unary_client_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .json()
    .build()
    .await?;

// One call for the whole batch; it returns once every record is durable.
client.ingest_records(batch).await?;
```

Build the client once per table and reuse it. `build()` sends nothing; the connection opens on the first call. An endpoint that can't be parsed fails `build()` with `InvalidZerobusEndpointError`. The client is `Send + Sync`, so you can share it across tasks with an `Arc`, and concurrent calls run in parallel.

How a call behaves:

- **All-or-nothing:** one invalid record rejects the whole batch.
- **Validation:** every record must be exactly one JSON object. Otherwise the call fails with `InvalidArgument`, names the 0-based index of a bad record, and sends nothing. Field names and types are checked by the server.
- **Size limit:** `max_ingest_payload_bytes` applies to the whole request body, including the brackets and commas. It must be at least 1. A larger batch fails with `InvalidArgument` before any network I/O.
- **Retries:** a retryable error is retried `recovery_retries` times. Each retry waits `recovery_backoff_ms` plus random jitter of up to the same amount, or at least the server's `RetryInfo` delay after a `ResourceExhausted` rejection, or at least a token endpoint's `Retry-After` after a 408 or 429 (honored up to 60 s; at the cap, with the default 2 s backoff, a retry waits 60 to 120 s). A retried batch can be written twice if an earlier attempt reached the server (at-least-once). With `recovery(false)`, nothing is retried, so the SDK never writes a batch twice.
- **Timeout:** `server_lack_of_ack_timeout_ms` bounds each attempt, from getting the headers until the server confirms the batch. It must be at least 1.
- **Errors:** a failed call returns `ZerobusError::UnaryIngestError` with the gRPC status. An attempt that timed out has `GrpcCode::DeadlineExceeded`. If getting the headers fails, the call returns the headers provider's error instead, such as `TokenFetchError`, after retrying it if it is retryable. A server that can't be reached, for example after a DNS, connection or TLS handshake failure, returns `UnaryIngestError` with `GrpcCode::Unavailable`, which is retried. TLS file content that the SDK can't use, such as a certificate that doesn't match the key during a rotation, or a proxy connector that can't be set up returns `ChannelCreationError`, which is retried. Settings the SDK can't use return `InvalidArgument`, are not retried and send nothing: a missing or unreadable TLS file, unusable TLS material passed as PEM data, or an unparsable proxy URL (on the first call), or a custom header with an invalid name or value. A table name or `authorization` value from the headers provider that isn't a valid HTTP header value returns `InvalidTableName` or `InvalidUCTokenError`, which is not retried.
- **Records:** the same JSON record types as streams: `JsonValue`, `JsonString`, or `String`.

**Connection:** all unary clients of one SDK share one HTTP/2 connection, separate from streams and unaffected by `connection_per_stream`. While a call is in flight, the connection sends keepalive pings, so a connection that dropped silently between calls is detected and the retry opens a new one. Many threads writing many tables through their own unary clients share that one connection; for that much traffic, use streams.

**Settings:** the builder offers `table()`, the authentication setters, `json()`, `recovery()`, `recovery_retries()`, `recovery_backoff_ms()`, `server_lack_of_ack_timeout_ms()`, and `max_ingest_payload_bytes()`, with the same defaults as streams. Stream-only settings are not offered.

See [`examples/json/unary.rs`](examples/json/unary.rs) for a complete program.

## Client-side warnings

The SDK logs a `WARN`-level message via [`tracing`](https://docs.rs/tracing) when **100 or more** streams for the same table are opened within a 60-second sliding window. This usually indicates a "one stream per record" misuse pattern; for sparse traffic, a [unary client](#unary-ingestion-sparse-traffic) needs no stream. The warning fires again if the rate drops below the threshold and later surges again.

To suppress, set the environment variable before starting the process:

```bash
ZEROBUS_SDK_WARNINGS_ENABLED=false
```

Also accepts `0` or `no`.

## Configuration Options

### SDK builder options

| Method | Default | Description |
|--------|---------|-------------|
| `endpoint(...)` | Required | Set the Zerobus API endpoint. |
| `unity_catalog_url(...)` | Unset | Set the Databricks workspace URL. Required for built-in OAuth or federated authentication (both exchange tokens at this URL). |
| `tls_config(...)` | System CA certificates | Provide custom TLS configuration. |
| `application_name(...)` | Unset | Append an application identifier to the SDK's HTTP `user-agent` header. The SDK value in the header becomes `zerobus-sdk-rs/<version>[ producer/<id>][ <application_name>]`. `build()` also fails if a producer id is set and the application name is not ASCII, because the server drops a non-ASCII `user-agent`. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. |
| `producer_id(...)` | Unset | Set a producer id that names the application or component that writes the data. Unlike `application_name`, which names the client software and its version (for example `my-app/1.0`), the producer id is a stable name for the writer, with no version. Sent as a `producer/<id>` token in the `user-agent` header on every request, unary calls included. The value is trimmed; a blank value means no producer id. After trimming it must be at most 128 bytes of ASCII letters, digits and ``!#$%&'*+-.^_`\|~/``, or `build()` returns `ZerobusError::InvalidArgument`. A `user-agent` value returned by a `HeadersProvider` is sent before the SDK value in the same header. If a headers provider also sends a `producer/` token, the server uses the provider's token, because the provider value comes first in the header ([#1221](https://github.com/databricks/zerobus-sdk/issues/1221)). `build()` also fails if a producer id is set and the application name is not ASCII. A `user-agent` from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII `user-agent`. |
| `connection_per_stream(bool)` | `true` | Give each JSON/protobuf stream a dedicated gRPC connection. Pass `false` to multiplex streams over one shared HTTP/2 connection. Arrow Flight streams are unaffected because they already use dedicated connections. |
| `token_cache_enabled(bool)` | `true` | Enable or disable token caching for the built-in OAuth and federated paths. |
| `token_refresh_buffer(Duration)` | 5 minutes | Set how long before expiry a cached OAuth or federated token is refreshed. |

HTTP/2 multiplexes logical streams over one TCP connection. On high-throughput
workloads over the public internet, packet loss and TCP retransmissions can
cause head-of-line blocking that stalls every stream on that connection and
reduces aggregate throughput. Dedicated connections isolate that loss. If you
run many smaller, low-throughput streams, set `connection_per_stream(false)`;
shared multiplexing is recommended there to reduce connection overhead.

### StreamConfigurationOptions

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_inflight_requests` | `usize` | 1,000,000 | Maximum unacknowledged requests in flight. Minimum 1: 0 fails with a non-retryable `InvalidArgument` when the stream is built. For a mux, this is divided evenly across sub-streams using integer division. Maximum 576,460,752,303,423,487 on 64-bit targets and lower on 32-bit targets: a larger value fails with a non-retryable `InvalidArgument` when the stream is built, and so does a value below the maximum whose memory cannot be reserved. On Linux, the OS can still kill the process later if it overcommits memory. |
| `recovery` | `bool` | true | Enable automatic stream recovery on failure. With `false`, a lost stream is not reconnected and `recovery_retries` is ignored, so the first open is not retried either unless `create_retries` is set |
| `recovery_timeout_ms` | `u64` | 15,000 | Timeout for recovery operations (ms) |
| `recovery_backoff_ms` | `u64` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s |
| `recovery_retries` | `u32` | 4 | Maximum number of recovery attempts. Reconnects after a lost stream always use it. The first open uses it too while `create_retries` is unset and `recovery` is on |
| `create_retries` | `Option<u32>` | `None` | Maximum number of retries of the first open (`build()`, `recreate_stream()`, or `resume()` on a persistent stream). `Some(n)` applies even with `recovery(false)`. `None` uses `recovery_retries` when `recovery` is on and no retries when it is off. Reconnects are not affected. See [fail fast on open](#fail-fast-on-open-keep-reconnects) |
| `server_lack_of_ack_timeout_ms` | `u64` | 60,000 | Timeout waiting for server acks (ms). Minimum 1: 0 fails with a non-retryable `InvalidArgument` when the stream is built. |
| `flush_timeout_ms` | `u64` | 300,000 | Timeout for flush operations (ms) |
| `max_ingest_payload_bytes` | `usize` | 10 MiB - 64 KiB (10,420,224) | Maximum total record bytes in one `ingest_record_offset()` or `ingest_records_offset()` call. A larger call fails with a non-retryable `InvalidArgument` before any network I/O. Minimum 1: 0 fails with a non-retryable `InvalidArgument` when the stream is built. See [Payload Size Limit](#payload-size-limit). |
| `record_type` | `RecordType` | `RecordType::Proto` | Record serialization format (`Proto`, `Json`, or `Avro` with the `avro` feature); set by the stream builder |
| `stream_paused_max_wait_time_ms` | `Option<u64>` | `None` | Max time to wait for outstanding acknowledgments after the server signals close (`None` = the full server duration, `Some(0)` = do not wait, `Some(x)` = the smaller of `x` and the server duration). A bounded request/response drain still runs after the ACK wait. |
| `ack_callback` | `Option<Arc<dyn AckCallback>>` | `None` | **Ordinary JSON and Protocol Buffer gRPC streams only.** Optional callback for acknowledgment notifications. Multiplexed streams use the builder's `multiplexed_ack_callback` method; Arrow Flight does not support acknowledgment callbacks. |
| `callback_max_wait_time_ms` | `Option<u64>` | `Some(5_000)` | **JSON and Protocol Buffer gRPC streams only.** Maximum time to wait for callback processing to complete after closing the stream (`None` = wait indefinitely, `Some(x)` = wait up to `x` ms) |

### ArrowStreamConfigurationOptions

| Field | Type | Default | Description |
|-------|------|---------|-------------|
| `max_inflight_batches` | `usize` | 1,000 | Maximum accepted batches awaiting acknowledgment; bounds memory and applies backpressure. Maximum 2,305,843,009,213,693,951 on 64-bit targets and lower on 32-bit targets: a larger value fails with a non-retryable `InvalidArgument` when the stream is built. In-flight batches allocate nothing up front. |
| `recovery` | `bool` | true | Reconnect and replay unacknowledged batch suffixes after retryable failures. With `false`, a lost stream is not reconnected and `recovery_retries` is ignored, so the first open is not retried either unless `create_retries` is set |
| `recovery_timeout_ms` | `u64` | 15,000 | Timeout for one recovery attempt (ms) |
| `recovery_backoff_ms` | `u64` | 2,000 | Base delay between retry attempts (ms); plus jitter of up to the same amount; a longer server RetryInfo delay takes its place (a 60 s delay waits 60 to 120 s); a token endpoint's `Retry-After` after a 408 or 429 applies the same way, honored up to 60 s; the first reconnect after a clean server rotation waits only a random 0 to 250 ms (at most this value) |
| `recovery_retries` | `u32` | 4 | Maximum recovery attempts. Reconnects after a lost stream always use it. The first open (`build_arrow()`) uses it too while `create_retries` is unset and `recovery` is on |
| `create_retries` | `Option<u32>` | `None` | Maximum number of retries of the first open (`build_arrow()` or `recreate_arrow_stream()`). `Some(n)` applies even with `recovery(false)`. `None` uses `recovery_retries` when `recovery` is on and no retries when it is off. Reconnects are not affected. See [fail fast on open](#fail-fast-on-open-keep-reconnects) |
| `server_lack_of_ack_timeout_ms` | `u64` | 60,000 | Maximum pending lifetime for the oldest submitted batch on an active connection. Minimum 1: 0 fails with a non-retryable `InvalidArgument` when the stream is built. |
| `flush_timeout_ms` | `u64` | 300,000 | Timeout for `flush()`, `wait_for_offset()`, and the explicit-close acknowledgment wait |
| `connection_timeout_ms` | `u64` | 30,000 | Timeout for Flight connection establishment |
| `compression` | `ArrowCompression` | `FallbackToLegacy` (uses `ipc_compression`) | Payload compression, set with `StreamBuilder::compression`: `IpcZstd`, `IpcLz4`, `GrpcZstd`, or `Uncompressed`. `GrpcZstd` compresses each whole gRPC request message, which is often smaller than IPC compression for wide or sparse schemas but can use more client CPU, especially on narrow, dense schemas. See the [Arrow example](examples/arrow/README.md#compression) |
| `ipc_compression` | `Option<CompressionType>` | `Some(ZSTD)` | Deprecated: use `compression`. Arrow IPC compression, used only when `compression` is `FallbackToLegacy` |
| `dictionary_handling` | `ArrowDictionaryHandling` | `Hydrate` | How dictionary-encoded columns are sent: `Hydrate` decodes them on the client, `Resend` and `Delta` send Arrow IPC dictionaries. Zerobus does not support Arrow dictionaries yet, so keep `Hydrate` |
| `stream_paused_max_wait_time_ms` | `Option<u64>` | `None` | ACK-wait cap during server rotation; `None` uses the available server grace, while `Some(0)` skips ACK waiting but not bounded transport cleanup |

```rust
let stream = sdk
    .stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .arrow(schema)
    .max_inflight_batches(1_000)
    .connection_timeout_ms(30_000)
    .compression(databricks_zerobus_ingest_sdk::ArrowCompression::IpcZstd)
    .build_arrow()
    .await?;
```

By default, dictionary-encoded columns are decoded on the client and sent as
plain values. `.dictionary_handling(ArrowDictionaryHandling::Resend)` sends the
dictionaries instead. `Delta` also sends dictionaries, but when a batch's
dictionary starts with the previous batch's values for that column, it sends
only the new values; otherwise it sends the full dictionary. Zerobus does not
support Arrow dictionaries yet, so keep the default, `Hydrate`. Until it does,
`Resend` or `Delta` with dictionary-encoded columns makes stream creation fail
with `ZerobusError::InvalidSchema`.

For Arrow Flight streams, `server_lack_of_ack_timeout_ms` is an
absolute limit on how long the oldest batch may remain pending during normal
stream operation, not an inactivity timeout. No timer runs while the stream is
idle or while a batch is buffered but not submitted. For the oldest submitted
pending batch, the deadline is based on when it became pending; responses and
partial acknowledgments do not pause or extend it. Replayed batches receive a
fresh deadline after the full replay completes and acknowledgment processing
can resume on the recovered connection. Configure this timeout together with
`max_inflight_batches` so the server can acknowledge a full allowed backlog
within the timeout.

Arrow stream construction rejects `recovery_timeout_ms` and
`server_lack_of_ack_timeout_ms` values whose deadlines cannot be represented by
the platform monotonic clock. Server-advertised graceful-rotation periods are
capped at one year. If `ack_callback` or `multiplexed_ack_callback` was
configured on the builder, `build_arrow()` returns
`ZerobusError::InvalidArgument` instead of silently ignoring the callback. With
the `pat-auth` feature, it also returns `ZerobusError::InvalidArgument` before
connecting if the builder authenticates with `.personal_access_token(...)`.

For internal lifecycle, offset, recovery, and concurrency details, see the
[Arrow Flight maintainer architecture guide](https://github.com/databricks/zerobus-sdk/blob/main/rust/sdk/src/stream/arrow/README.md).

**JSON / protobuf example:**

```rust
let stream = sdk
    .stream_builder()
    .table("catalog.schema.orders")
    .oauth(client_id, client_secret)
    .json()
    .max_inflight_requests(50_000)
    .recovery(true)
    .recovery_timeout_ms(20_000)
    .recovery_retries(5)
    .flush_timeout_ms(600_000)
    .build()
    .await?;
```

## Proxy Configuration

JSON / Protocol Buffer and Arrow Flight streams use the same proxy policy for initial connections,
automatic recovery, and stream recreation. By default, the SDK uses the first non-empty
proxy variable in this order:

1. `grpc_proxy`, then `GRPC_PROXY`
2. `https_proxy`, then `HTTPS_PROXY`
3. `http_proxy`, then `HTTP_PROXY`

Set `no_grpc_proxy`/`NO_GRPC_PROXY`, falling back to `no_proxy`/`NO_PROXY`, to a
comma-separated list of host suffixes that should connect directly. `*` bypasses the
proxy for every host. Both `http://` and `https://` CONNECT proxies are supported;
HTTPS proxy certificates are validated with the system trust store.

For application-specific routing, install a `ConnectorFactory` with
`ZerobusSdkBuilder::connector_factory`. A caller-supplied factory completely replaces
environment discovery and must implement any desired no-proxy rules itself. Returning
`None` connects directly; returning a `ProxyConnector` created with
`ProxyConnector::new` uses that proxy. The selected factory is retained for every Arrow
replacement channel.

## Error Handling

The SDK categorizes errors as **retryable** or **non-retryable**:

### Retryable Errors
Auto-recovered if `recovery` is enabled:
- Network failures
- Connection timeouts
- Temporary server errors
- Stream closed by a retryable transport or server failure. Once `is_closed()` is true, the SDK has stopped recovering: every ingest returns the stored cause, so recreate the stream (for example with `recreate_stream`) and retry there. For a `PersistentStream`, `resume()` its saved `stream_id` instead and replay only the records above the resumed stream's `resume_watermark()`.
- `ChannelCreationError` - The SDK couldn't open a channel, for example while TLS certificate files are being replaced
- `TokenTemporarilyUnavailable` - The OAuth token endpoint returned a 408 or 429. The SDK honors the response's `Retry-After` header, capped at 60 s. A retry waits between the larger of the hint and `recovery_backoff_ms` and twice that value (60 to 120 s at the cap with the default 2 s backoff). Without a usable hint, the normal backoff applies. With the defaults, four retries of a first stream open or unary call can add up to 8 minutes of backoff, excluding attempt time. A lost gRPC stream can also wait once before its first reconnect. Lower `create_retries` for a first open or `recovery_retries` for recovery and unary calls to fail sooner.

### Non-Retryable Errors
Require manual intervention:
- `InvalidUCTokenError` - Invalid OAuth credentials; a token endpoint 408 or 429 is not this error — it returns the retryable `TokenTemporarilyUnavailable` instead
- `InvalidTableName` - Table doesn't exist or invalid format
- `InvalidZerobusEndpointError` - The Zerobus endpoint isn't a valid URI
- `InvalidArgument` - Invalid parameters, schema mismatch, or payload too large (see [Payload Size Limit](#payload-size-limit))
- `InvalidStateError` - Ingest attempted after the caller started closing the stream
- `InvalidSchema` (Arrow Flight) - The client's Arrow schema does not match the target Delta table (see [Schema Mismatch](#schema-mismatch-arrow-flight))
- `Code::Unauthenticated` - Authentication failure
- `Code::PermissionDenied` - Insufficient table permissions
- `Code::FailedPrecondition` - The server is not in the state the operation requires, for example ingestion blocked for the workspace. Reconnecting cannot change that state; correct the condition before retrying or reopening

`Code::Unauthenticated` and `Code::PermissionDenied` remain globally non-retryable and
require manual intervention. The SDK invalidates the rejected credentials on every such
rejection, whatever the retry settings. During initial stream setup only, if the first
open has at least one retry (`create_retries` when set, even with `recovery(false)`;
otherwise `recovery_retries` when recovery is enabled), the SDK may also spend at most
one of those retries on another setup attempt with a refreshed credential. A second
authentication rejection is terminal. This one-shot setup exception does not change
reconnect behavior. A unary call applies the same rule to each call, with
`recovery_retries` as its retry count when recovery is enabled.

`SchemaFetchError`, from [fetching a schema from Unity Catalog](#dynamic-protobuf-stream), is never retried by the SDK. Its `retryable` flag marks a transient failure (a network error, 408, 429, or 5xx), but the caller owns retry and backoff. `status` holds the HTTP status when Unity Catalog responded, so a 401 (refresh the token) can be told apart from a 403 or a 404.

### Schema Mismatch (Arrow Flight)

(Requires `features = ["arrow-flight"]`.)

When the server rejects an Arrow Flight stream because the client's schema no longer matches the target Delta table — for example, a column was added to or dropped from the table — the SDK surfaces a structured `ZerobusError::InvalidSchema` rather than an opaque `CreateStreamError`. This applies both to initial stream setup (`build_arrow()`) and to mid-stream reconnects: a schema change detected during recovery is surfaced immediately (via `wait_for_offset` / `flush`) instead of being retried until the recovery budget drains.

`InvalidSchema` carries the raw, machine-readable facts the server reported so you can branch programmatically instead of parsing the message string. The SDK deliberately does not decide whether a mismatch is recoverable — that policy is yours (for example, re-resolving the table schema from Unity Catalog and rebuilding the stream):

```rust
use databricks_zerobus_ingest_sdk::{SchemaValidationCause, ZerobusError};

match stream.wait_for_offset(offset).await {
    Ok(()) => { /* durable */ }
    // `InvalidSchema` is #[non_exhaustive], so match with `..`.
    Err(ZerobusError::InvalidSchema { causes, error_code, message, .. }) => {
        // `causes` are typed tokens (e.g. FieldNotInTable, MissingRequiredColumn);
        // `error_code` is the server's numeric code (e.g. "8001") for telemetry;
        // `message` carries per-field detail for diagnostics.
        let drift_only = !causes.is_empty()
            && causes.iter().all(|c| matches!(
                c,
                SchemaValidationCause::FieldNotInTable
                    | SchemaValidationCause::MissingRequiredColumn
            ));
        if drift_only {
            // Re-resolve the table schema and rebuild the stream, then replay.
        } else {
            // e.g. TypeIncompatible — a re-resolve won't help; surface to the operator.
        }
        let _ = (error_code, message);
    }
    Err(e) => { /* handle other errors */ }
}
```

`SchemaValidationCause` is `#[non_exhaustive]` and includes an `Unknown(String)` variant, so a newer server cause the SDK doesn't recognize is still surfaced rather than dropped.

### Variant Extension Annotation (Arrow Flight)

(Requires `features = ["arrow-flight"]`.)

`arrow_schema_from_uc_columns` / `arrow_schema_from_uc_schema` build an Arrow schema from Unity Catalog columns. By default `VARIANT` columns become a plain `Struct<metadata, value>` with no marker. Set `annotate_variant_extension` on `ArrowSchemaOptions` to also tag every variant field (top-level and nested) with the canonical `arrow.parquet.variant` Arrow extension, so downstream consumers can tell which fields are variants:

```rust
use databricks_zerobus_ingest_sdk::schema::{
    arrow_schema_from_uc_columns_with_options, ArrowSchemaOptions, UcColumn,
};

let mut options = ArrowSchemaOptions::default();
options.annotate_variant_extension = true;
let schema = arrow_schema_from_uc_columns_with_options(&uc_columns, &options)?;
# Ok::<(), databricks_zerobus_ingest_sdk::schema::SchemaError>(())
```

The physical `Struct<metadata, value>` shape is unchanged. Leave it off (the default) unless a consumer needs the marker: the Arrow Flight server's target schema is unmarked, so a marked schema forces a per-batch server-side cast. If you enable it, build your `RecordBatch` from the same marked schema — `ingest_batch` compares schemas including field metadata and rejects a marked-stream/unmarked-batch mismatch locally.

### Omitting Columns With Defaults (Arrow Flight)

(Requires `features = ["arrow-flight"]`.)

The server fills a column's `DEFAULT` value only for columns that the stream schema leaves out. A column sent with `NULL` values stays `NULL`. Because every batch must match the stream schema exactly, a schema that lists a defaulted column forces you to send it, and its default never applies. Set `omit_columns_with_defaults` on `ArrowSchemaOptions` to leave top-level columns that have a `DEFAULT` out of the generated schema:

```rust
use databricks_zerobus_ingest_sdk::schema::{
    arrow_schema_from_uc_schema_with_options, ArrowSchemaOptions,
};

let mut options = ArrowSchemaOptions::default();
options.omit_columns_with_defaults = true;
let schema = arrow_schema_from_uc_schema_with_options(&uc_schema, &options)?;
# Ok::<(), databricks_zerobus_ingest_sdk::schema::SchemaError>(())
```

The SDK reads the default from the `CURRENT_DEFAULT` entry in the `metadata` of the column's `type_json`. If `type_json` is missing, empty, or has no such entry, the column is kept. Fields nested inside a `STRUCT` are never omitted. Your `RecordBatch`es must not contain the omitted columns. A column whose default is an expression, such as `current_timestamp()`, is omitted like any other, so the server must be able to fill it; otherwise it rejects the stream. The option is `false` by default. That default may change to `true` in a future release, so set it explicitly if you depend on either behavior.

### Payload Size Limit

The Zerobus server applies a **10 MiB limit** to the raw record bytes of an ingest call, and *additionally* enforces a transport-layer limit on the full serialized request (record bytes plus protobuf framing and stream metadata). The SDK enforces a limit client-side so you get an immediate `InvalidArgument` error rather than a server rejection:

```rust
// This will immediately return Err(ZerobusError::InvalidArgument(...))
let oversized = vec![0u8; 11 * 1024 * 1024];
let result = stream.ingest_record_offset(oversized).await;
// Err: Ingest payload too large: 11534336 bytes exceeds the configured limit of 10420224 bytes
```

The limit applies to the total encoded size of the call — the sum of all record bytes passed to `ingest_record_offset` or `ingest_records_offset`. For a batch on a stream, a multiplexed stream, or a [unary client](#unary-ingestion-sparse-traffic), the SDK stops at the first record that takes the total over the limit, so an oversized batch is never built in full. The call then fails as a whole and queues or sends no records; the error names the 0-based index of that record and the total size up to it, so resend the whole batch in smaller parts, not only the records from that index on. Split large payloads across multiple calls to stay within the limit. For a unary client, the total counts the whole request body, including the JSON array brackets and commas.

The default limit is set **slightly below 10 MiB** to leave headroom for the request envelope, so that a payload accepted client-side isn't later rejected by the server's transport layer. It is configurable per stream via the builder (JSON, Protocol Buffer and Avro streams only — Arrow Flight streams do not enforce this limit, and setting it before `build_arrow()` logs a warning):

```rust
let stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .oauth("client-id", "client-secret")
    .json()
    .max_ingest_payload_bytes(5 * 1024 * 1024) // 5 MiB
    .build()
    .await?;
```

**Check if an error is retryable:**

```rust
match stream.ingest_record_offset(payload).await {
    Ok(offset) => {
        stream.wait_for_offset(offset).await?;
    }
    Err(e) if e.is_retryable() => {
        // The SDK retries while recovery is enabled and has retries left. Once
        // the stream is closed (`is_closed()`) it has stopped: recreate the
        // stream (for example with `recreate_stream`) and retry there.
        eprintln!("Retryable error: {}", e);
    }
    Err(e) => {
        eprintln!("Fatal error, manual intervention needed: {}", e);
        return Err(e.into());
    }
}
```

## Examples

### Complete Working Examples

The `examples/` directory contains working examples covering different serialization formats and ingestion patterns:

| Example | Serialization | Ingestion | Run with |
|---------|--------------|-----------|----------|
| `json/single.rs` | JSON | Single-record | `cargo run -p rust-examples-json --example json_single` |
| `json/batch.rs` | JSON | Batch | `cargo run -p rust-examples-json --example json_batch` |
| `json/persistent.rs` | JSON | Persistent create/resume | `cargo run -p rust-examples-json --example json_persistent` |
| `json/unary.rs` | JSON | Unary batch | `cargo run -p rust-examples-json --example json_unary` |
| `proto/compiled/single.rs` | Protocol Buffers | Single-record | `cargo run -p rust-examples-proto --example proto_compiled_single` |
| `proto/compiled/batch.rs` | Protocol Buffers | Batch | `cargo run -p rust-examples-proto --example proto_compiled_batch` |
| `proto/dynamic/single.rs` | Protocol Buffers (runtime schema) | Single-record | `cargo run -p rust-examples-proto --example proto_dynamic_single` |
| `proto/dynamic/batch.rs` | Protocol Buffers (runtime schema) | Batch | `cargo run -p rust-examples-proto --example proto_dynamic_batch` |
| `avro/single.rs` | Avro (Beta) | Single-record | `cd examples/avro && cargo run --example avro_single` |
| `avro/batch.rs` | Avro (Beta) | Batch | `cd examples/avro && cargo run --example avro_batch` |
| `avro/multiplexed.rs` | Avro (Beta) | Multiplexed | `cd examples/avro && cargo run --example avro_multiplexed` |

> The Avro examples live in an excluded crate (`examples/avro`), so they run with `cd examples/avro` rather than `-p`.

Check [`examples/README.md`](https://github.com/databricks/zerobus-sdk/blob/main/rust/examples/README.md) for setup instructions and detailed comparisons.

### Stream Recovery

```rust
let sdk = ZerobusSdk::builder()
    .endpoint(server_endpoint)
    .unity_catalog_url(workspace_url)
    .build()?;

let mut stream = sdk
    .stream_builder().table("catalog.schema.table")
    .oauth(client_id, client_secret)
    .json()
    .build()
    .await?;

// Ingest data...
match stream.close().await {
    Err(_) => {
        // Stream failed, recreate with unacked records
        stream = sdk.recreate_stream(&stream).await?;
    }
    Ok(_) => println!("Closed successfully"),
}
```

### Fail fast on open, keep reconnects

Opening a stream retries a retryable error up to the first-open retry count. `create_retries` sets that count separately from `recovery_retries`, which governs reconnects after a stream is lost. `recreate_stream()` and `recreate_arrow_stream()` open their replacement stream the same way, so the first-open retry count applies to them too. With `create_retries(0)`, a refused open fails `build()` at once, while a stream that has opened still reconnects under `recovery_retries`. The trade-off: with `create_retries(0)` an auth rejection on the first open is not retried either. The SDK still invalidates the rejected token, but `build()` fails with the authentication error instead of retrying once with a fresh token, so a build that would have recovered from a stale OAuth token fails. This is an opt-in setting for callers that prefer to fail fast on open; by default, the first open and reconnects both use `recovery_retries`, and `recovery(false)` turns off both.

```rust
let stream = sdk
    .stream_builder()
    .table("catalog.schema.table")
    .oauth(client_id, client_secret)
    .json()
    .recovery(true)
    .recovery_retries(4)  // reconnects after the stream is lost
    .create_retries(0)    // the first open fails at once on a retryable error
    .build()
    .await?;
```

The opposite also works: `recovery(false).create_retries(n)` retries the first open up to `n` times but never reconnects a stream that was lost.

## Tests

Integration tests live in the `tests/` crate and run against lightweight mock Zerobus servers: a gRPC server, and an Arrow Flight server behind the `arrow-flight` feature. Both run on the shared stream engine in `test-support/src/stream/`.

- gRPC mock: `test-support/src/grpc/mod.rs`
- Arrow Flight mock (feature `arrow-flight`): `test-support/src/flight/`
- Test suite: `tests/src/rust_tests.rs`

Run tests with logs:

```bash
cargo test -p tests -- --nocapture
```

`tests/src/unary_live_tests.rs` tests the unary client against a real Zerobus server instead. Like the Java and TypeScript integration tests, it runs only when `ZEROBUS_SERVER_ENDPOINT`, `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`, `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET` are set, and otherwise passes without doing anything. `make test` also runs it whenever these variables are set. The table needs the columns `device_name STRING, temp INT, humidity BIGINT`, and the service principal needs `USE CATALOG` on the catalog, `USE SCHEMA` on the schema, and `MODIFY` and `SELECT` on the table:

```bash
cargo test -p tests --test unary_live_tests -- --nocapture
```

## Best Practices

1. **Reuse SDK Instances** - Create one `ZerobusSdk` per application and reuse for multiple streams
2. **Always Close Streams** - Use `stream.close().await?` to ensure all data is flushed
3. **Confirm with `flush()`, not per-record waits** - The idiomatic flow is to ingest in a loop and `flush()` once (or periodically). Use `wait_for_offset()` only when a specific record must be confirmed individually — calling it after every record serializes the pipeline into one round-trip per record.
4. **Choose the Right Ingestion Method**:
   - Use `ingest_records_offset()` for high throughput batch ingestion
   - Use `ingest_record_offset()` when processing records individually
   - Both return offsets directly; confirm with `flush()` at the end, or `wait_for_offset()` only when you need per-record confirmation
5. **Tune Inflight Limits** - Adjust `max_inflight_requests` based on memory and throughput needs
6. **Enable Recovery** - Always set `recovery: true` in production environments
7. **Use Ack Callbacks for async tracking** - Register an `ack_callback` for metrics/logging instead of blocking on `wait_for_offset()`
8. **Monitor Errors** - Log and alert on non-retryable errors
9. **Validate Schemas** - Use the schema generation tool to ensure type safety (for Protocol Buffers)
10. **Secure Credentials** - Never hardcode secrets; use environment variables or secret managers
11. **Test Recovery** - Simulate failures to verify your error handling logic
12. **Use Multiplexing for Stream Bottlenecks** - When you need more throughput than one gRPC stream can provide and do not require global ordering, select `.multiplexed(n)`
13. **Use Unary Clients Only for Sparse Traffic** - Send batches with `ingest_records()`, never one record per call in a loop; for continuous ingestion, use a stream

## API Reference

### `ZerobusSdk`

Main entry point for the SDK.

**Builder:**
```rust
let sdk = ZerobusSdk::builder()
    .endpoint(server_endpoint)  // Required
    .unity_catalog_url(workspace_url)  // Optional with custom headers
    .tls_config(Arc::new(SecureTlsConfig::new()))  // Optional, defaults to SecureTlsConfig
    .build()?;
```

**Methods:**

```rust
pub fn stream_builder(&self) -> StreamBuilder<'_>
```
Returns a fluent builder for creating ingestion streams. All setters can be called in any order. Call `validate()` to check the configuration without opening a stream, or `build()` / `build_arrow()` to open the stream. See [Create a Stream](#4-create-a-stream) for usage.

```rust
pub fn persistent_stream_builder(&self) -> PersistentStreamBuilder<'_>
```
Returns a fluent builder for persistent streams. Requires `features = ["eos"]`; the API is Beta. See [Persistent Stream](#persistent-stream-beta-opt-in) for usage.

```rust
pub fn unary_client_builder(&self) -> UnaryClientBuilder<'_>
```
Returns a fluent builder for a unary client bound to one table. See [Unary Ingestion](#unary-ingestion-sparse-traffic) for usage.

```rust
pub async fn recreate_stream(
    &self,
    stream: &ZerobusStream
) -> ZerobusResult<ZerobusStream>
```
Recreates a failed stream, preserving and re-ingesting unacknowledged records.
Each stream can be recreated once, so its records are not replayed twice. A second
recreate of the same stream, or one that starts while another runs, fails with a
non-retryable `ZerobusError::InvalidStateError`; recreate the returned stream instead.
The same rule applies to `ZerobusSdk::recreate_arrow_stream`.

### `ZerobusStream`

Represents an active ingestion stream.

**Methods:**
```rust
pub async fn ingest_record_offset(
    &self,
    payload: impl Into<PreparedInput>
) -> ZerobusResult<OffsetId>
```
Ingests a single record — any record wrapper or raw payload matching the stream's format (see [Ingest Data](#5-ingest-data)). The await queues the record for sending and returns the logical offset ID directly. Use `wait_for_offset()` to explicitly wait for server acknowledgment of this offset.

```rust
pub async fn ingest_records_offset(
    &self,
    payloads: Vec<impl Into<PreparedInput>>
) -> ZerobusResult<Option<OffsetId>>
```
Ingests multiple records as a batch with all-or-nothing semantics. The entire batch either succeeds or fails as a unit. The await queues the batch for sending and returns the logical offset ID directly (or `None` for empty batches). Use `wait_for_offset()` to explicitly wait for server acknowledgment.

```rust
pub async fn wait_for_offset(&self, offset_id: OffsetId) -> ZerobusResult<()>
```
Waits for acknowledgment of a specific logical offset. Use this method with offsets returned from `ingest_record_offset()` or `ingest_records_offset()` to explicitly wait for server acknowledgment.

```rust
pub async fn flush(&self) -> ZerobusResult<()>
```
Flushes all pending records and waits for acknowledgment.

```rust
pub async fn close(&mut self) -> ZerobusResult<()>
```
Flushes and closes the stream gracefully.

```rust
pub async fn get_unacked_records(&self) -> ZerobusResult<impl Iterator<Item = EncodedRecord>>
```
Returns an iterator over all unacknowledged records as individual `EncodedRecord` items. This flattens batches into individual records. Only call after stream failure.

```rust
pub async fn get_unacked_batches(&self) -> ZerobusResult<Vec<EncodedBatch>>
```
Returns unacknowledged records grouped by batch, preserving the original batch structure. Records ingested together remain grouped:
- Each `ingest_record_offset()` call creates a batch containing one record
- Each `ingest_records_offset()` call creates a batch containing multiple records

Only call after stream failure.

Each `EncodedBatch` variant holds its records as a read-only `BatchRecords<T>`, which derefs to a slice, iterates by value or by reference, and converts to a `Vec` with `into_vec()`.

`EncodedRecord` and `EncodedBatch` are `#[non_exhaustive]`. The `Avro` variants exist only with the `avro` feature, and later releases may add record formats, so a `match` on either needs a `_` arm:

```rust
for record in stream.get_unacked_records().await? {
    match record {
        EncodedRecord::Json(json) => { /* ... */ }
        EncodedRecord::Proto(bytes) => { /* ... */ }
        _ => { /* Avro, or a format added in a later release */ }
    }
}
```

`stats()` returns a `StreamStats` snapshot, described in [Stream Statistics](#stream-statistics). `stats_reader()` returns a cloneable `StreamStatsReader`, whose `stats()` returns the same snapshot.

### `StreamBuilder`

Configure stream parameters via fluent setters; all configuration goes through the builder. See [Create a Stream](#4-create-a-stream) for usage and [Configuration Options](#configuration-options) for the full list of available setters and their defaults.

Calling `multiplexed(stream_count)` consumes the ordinary builder and returns a
`MultiplexedStreamBuilder`, which exposes `validate()`, `build()`, and (with
`arrow-flight`) `build_arrow()`.
Configure ordinary gRPC streams with `ack_callback`; configure gRPC mux streams with
`multiplexed_ack_callback`. Each terminal build rejects the other callback type.

### `PersistentStreamBuilder`

*(Requires `features = ["eos"]`; Beta.)*

Returned by `ZerobusSdk::persistent_stream_builder()`. It has the same setters as `StreamBuilder` for the table, authentication (`personal_access_token` also needs the `pat-auth` feature; `federated_auth` is not available here), `json()` and `compiled_proto()`, recovery and timeouts, backpressure limits, and acknowledgment callbacks. It also has a setter of its own:

```rust
pub fn offset_id_seed(self, seed: OffsetId) -> Self
```
Sets the offset of the first record of a new stream; without it, `build()` starts at 0. `seed` must be from 0 to 2^62. Only `build()` uses it: `build()` and `validate()` fail with `ZerobusError::InvalidArgument` for a seed outside that range, and `resume()` for any seed. The last call wins.

Two methods open a stream:

```rust
pub async fn build(self) -> ZerobusResult<PersistentStream>
```
Opens a new persistent stream. The server assigns its `stream_id`.

```rust
pub async fn resume(self, stream_id: impl Into<String>) -> ZerobusResult<PersistentStream>
```
Reconnects to an existing persistent stream. The table and record format must match the ones the stream was created with.

### `PersistentStream`

*(Requires `features = ["eos"]`; Beta.)*

An open persistent stream. See [Persistent Stream](#persistent-stream-beta-opt-in) for usage.

**Methods:**
```rust
pub fn stream_id(&self) -> Option<&str>
```
The durable stream ID. Save it to resume the stream later.

```rust
pub fn resume_watermark(&self) -> Option<OffsetId>
```
The offset before the first record this stream numbers, captured when it opened: the committed offset on a resume, `seed - 1` on a create with `offset_id_seed(seed)` above 0, and `None` otherwise. A snapshot that does not advance as acknowledgments arrive. New records get offsets from `resume_watermark() + 1`.

```rust
pub async fn ingest_record_offset(&self, payload: impl Into<EncodedRecord>) -> ZerobusResult<OffsetId>
pub async fn ingest_records_offset<I, T>(&self, payload: I) -> ZerobusResult<Option<OffsetId>>
```
Queue one record or one batch and return its offset. Each call uses one offset.

```rust
pub async fn flush(&self) -> ZerobusResult<()>
pub async fn wait_for_offset(&self, offset: OffsetId) -> ZerobusResult<()>
```
Wait for the server to acknowledge all pending records, or one offset.

```rust
pub async fn close(&mut self) -> ZerobusResult<()>
pub fn is_closed(&self) -> bool
```
Flush and end the connection, or check whether the stream is closed. A closed stream can be resumed with `resume()`.

```rust
pub fn stats(&self) -> StreamStats
pub fn stats_reader(&self) -> StreamStatsReader
```
Read the stream's counters, as on `ZerobusStream`. See [Stream Statistics](#stream-statistics).

### `UnaryClientBuilder`

Returned by `ZerobusSdk::unary_client_builder()`. Its setters have the same names and defaults as the matching `StreamBuilder` setters: `table()`, `oauth()`, `federated_auth()`, `headers_provider()`, `recovery()`, `recovery_retries()`, `recovery_backoff_ms()`, `server_lack_of_ack_timeout_ms()`, and `max_ingest_payload_bytes()`, plus `personal_access_token()` with the `pat-auth` feature (Private Preview). The format setter is `json()`.

```rust
pub fn validate(&self) -> ZerobusResult<()>
```
Checks that the table, authentication, and format are set, without network I/O.

```rust
pub async fn build(self) -> ZerobusResult<UnaryClient>
```
Validates the configuration and returns the client. Sends nothing; the connection opens on the first call. An endpoint that can't be parsed fails here with `ZerobusError::InvalidZerobusEndpointError`.

### `UnaryClient`

A client that ingests JSON records into one table without opening a stream. See [Unary Ingestion](#unary-ingestion-sparse-traffic) for usage.

**Methods:**
```rust
pub async fn ingest_records<I, T>(&self, records: I) -> ZerobusResult<UnaryIngestResult>
where
    I: IntoIterator<Item = T>,
    T: Into<PreparedInput>,
```
Sends all records in one call and returns once they are durable. An empty batch returns at once without sending anything.

```rust
pub async fn ingest_record(&self, record: impl Into<PreparedInput>) -> ZerobusResult<UnaryIngestResult>
```
The same as `ingest_records` with one record. For very sparse traffic only.

### `UnaryIngestResult`

The result of a successful unary ingest call. It has no fields: the server returns no data for `InsertRecords`. It is `#[non_exhaustive]`, so fields can be added later without a breaking change.

### `ZerobusArrowStream`

Available with `arrow-flight`. `stats()` and `stats_reader()` work as on `ZerobusStream`. See [Stream Statistics](#stream-statistics).

### `MultiplexedStream`

A managed group of 1–64 homogeneous gRPC sub-streams. Its `ingest_record()`
and `ingest_records()` methods return `MessageId`s, while `flush()`, `close()`,
and unacknowledged-record retrieval operate across all sub-streams.

### `MultiplexedArrowStream`

Available with `arrow-flight`. `ingest_batch()` and `ingest_ipc_batch()` return
`MessageId`s. `wait_for_message_id()` waits on the owning lane; `flush()`,
`close()`, and `get_unacked_batches()` operate across all lanes. Arrow callbacks
are unsupported.

### `AckCallback`

Trait for receiving acknowledgment notifications.

**Methods:**
```rust
pub trait AckCallback<Id = OffsetId>: Send + Sync {
    fn on_ack(&self, id: Id);
    fn on_error(&self, id: Id, error_message: &str);
}
```

- `on_ack()` - Called when a record/batch is successfully acknowledged
- `on_error()` - Called when a record/batch encounters an error

### `HeadersProvider`

Trait for custom authentication header providers.

**Methods:**
```rust
#[async_trait]
pub trait HeadersProvider: Send + Sync {
    async fn get_headers(&self) -> ZerobusResult<HashMap<&'static str, String>>;
    // Defaulted: drop cached state the server just rejected.
    async fn invalidate(&self) {}
    // Defaulted: `false` skips the one-shot auth retry at stream creation or on a unary call.
    fn can_refresh(&self) -> bool { true }
}
```

Implement this trait to provide custom authentication headers. The default implementation (`OAuthHeadersProvider`) handles OAuth 2.0 token management; `PatHeadersProvider` (feature `pat-auth`, Private Preview) sends a personal access token and returns
`false` from `can_refresh()`, so a rejected token fails stream creation or the unary call without a retry. Use this for:
- Custom token caching strategies
- Alternative authentication mechanisms
- Integration with centralized credential services

See [Custom Authentication](#custom-authentication) section for usage examples.

### `TlsConfig`

Trait for TLS configuration strategies.

**Implementations:**
- `SecureTlsConfig` (default) - Production TLS with system CA certificates
- `NoTlsConfig` - No-op TLS for testing with `http://` endpoints (requires `testing` feature)

```rust
pub trait TlsConfig: Send + Sync {
    fn tls_settings(&self) -> ZerobusResult<TlsSettings>;
}
```

### `TlsSettings`

Describes the TLS setup of a gRPC channel. `TlsSettings` implements `TlsConfig`. The `Debug` output never prints certificate or key material.

**Methods:**
```rust
pub fn new() -> Self                                  // TLS with the system CA certificates
pub fn plaintext() -> Self                            // No TLS (requires `testing` feature)
pub fn without_native_roots(self) -> Self             // Trust only the CA certificates you add
pub fn with_ca_certificate_pem(self, pem: impl Into<Vec<u8>>) -> Self
pub fn with_ca_certificate_file(self, path: impl Into<PathBuf>) -> Self             // Read on every new channel
pub fn with_client_identity_pem(self, cert_pem: impl Into<Vec<u8>>, key_pem: impl Into<Vec<u8>>) -> Self
pub fn with_client_identity_files(self, cert_path: impl Into<PathBuf>, key_path: impl Into<PathBuf>) -> Self  // Read on every new channel
pub fn with_domain_name(self, domain_name: impl Into<String>) -> Self
```

### `ZerobusError`

Error type for all SDK operations.

**Methods:**
```rust
pub fn is_retryable(&self) -> bool
```
Returns `true` if the error can be automatically recovered by the SDK.

```rust
pub fn grpc_status(&self) -> Option<&GrpcStatus>
```
Returns the gRPC status that the error variant keeps, or `None`.

`ZerobusError::CreateStreamError`, `ZerobusError::StreamClosedError`, and `ZerobusError::UnaryIngestError` carry a `GrpcStatus`. Use `code()` to read the gRPC status code as a `GrpcCode`, and `message()` to read the message:

```rust
use databricks_zerobus_ingest_sdk::{GrpcCode, ZerobusError};

match error {
    ZerobusError::StreamClosedError(status) if status.code() == GrpcCode::Unauthenticated => {
        // Refresh the credentials.
    }
    other => return Err(other),
}
```

### `GrpcStatus` and `GrpcCode`

`GrpcStatus` is the status that the server or the SDK reports for a failed stream. `GrpcCode` lists the 17 gRPC status codes and is `#[non_exhaustive]`. These types replace `tonic::Status` and `tonic::Code` in the public API, so a `tonic` upgrade does not change the SDK API.

```rust
impl GrpcStatus {
    pub fn new(code: GrpcCode, message: impl Into<String>) -> Self
    pub fn code(&self) -> GrpcCode
    pub fn message(&self) -> &str
    pub fn retry_delay(&self) -> Option<std::time::Duration>
}
```

`retry_delay()` returns the delay the server sent in a `RetryInfo` detail, or `None`. It is the server's hint, not the SDK's wait. `ZerobusError::grpc_status()` returns the `GrpcStatus` that the error variant keeps, or `None`; `None` does not prove the error was local.

## Language Bindings

This repository includes bindings for building SDKs in other languages.

### C FFI (`ffi/`)

C Foreign Function Interface for languages that can call C functions (Go, C#, C++, etc.).

```bash
# Build static and dynamic libraries
cargo build -p zerobus-ffi --release

# Output:
# target/release/libzerobus_ffi.a      (static library for Go, C++)
# target/release/libzerobus_ffi.so     (Linux dynamic library for C#)
# target/release/libzerobus_ffi.dylib  (macOS dynamic library for C#)
# target/release/zerobus_ffi.dll       (Windows dynamic library for C#)
# ffi/zerobus.h                        (C header file)
```

Pre-built binaries for all platforms are available in [GitHub Releases](https://github.com/databricks/zerobus-sdk/releases) with tags `ffi/vX.X.X`.

### JNI (`jni/`)

Java Native Interface bindings for the [Zerobus Java SDK](https://github.com/databricks/zerobus-sdk/tree/main/java).

```bash
# Build JNI library
cargo build -p zerobus-jni --release

# Output:
# target/release/libzerobus_jni.so     (Linux)
# target/release/libzerobus_jni.dylib  (macOS)
# target/release/zerobus_jni.dll       (Windows)
```

Pre-built binaries are available in [GitHub Releases](https://github.com/databricks/zerobus-sdk/releases) with tags `jni/vX.X.X`.

## Building from Source

For contributors or those who want to build and test the SDK:

```bash
git clone https://github.com/databricks/zerobus-sdk.git
cd zerobus-sdk/rust
cargo build --workspace
```

**Build specific components:**

```bash
# Build only SDK
cargo build -p databricks-zerobus-ingest-sdk

# Build only schema tool
cargo build -p tools

# Build and run JSON single-record example
cargo run -p rust-examples-json --example json_single

# Build and run JSON batch example
cargo run -p rust-examples-json --example json_batch

# Build and run JSON unary example
cargo run -p rust-examples-json --example json_unary

# Build and run Protocol Buffers single-record example (compiled schema)
cargo run -p rust-examples-proto --example proto_compiled_single

# Build and run Protocol Buffers batch example (compiled schema)
cargo run -p rust-examples-proto --example proto_compiled_batch

# Build and run Protocol Buffers dynamic-schema examples
cargo run -p rust-examples-proto --example proto_dynamic_single
cargo run -p rust-examples-proto --example proto_dynamic_batch

# Build and run Avro examples (Beta; excluded crate, enables the avro feature)
(cd examples/avro && cargo run --example avro_single)
(cd examples/avro && cargo run --example avro_batch)
```

## Community and Contributing

This is an open source project. We welcome contributions, feedback, and bug reports.

- **[Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/rust/CONTRIBUTING.md)**: Rust-specific development setup and workflow.
- **[General Contributing Guide](https://github.com/databricks/zerobus-sdk/blob/main/CONTRIBUTING.md)**: Pull request process, commit requirements, and policies.
- **[Changelog](https://github.com/databricks/zerobus-sdk/blob/main/rust/CHANGELOG.md)**: See the history of changes in the SDK.
- **[Security Policy](https://github.com/databricks/zerobus-sdk/blob/main/SECURITY.md)**: Read about our security process and how to report vulnerabilities.
- **[Developer Certificate of Origin (DCO)](https://github.com/databricks/zerobus-sdk/blob/main/DCO)**: Understand the agreement for contributions.
- **[Open Source Attributions](https://github.com/databricks/zerobus-sdk/blob/main/rust/NOTICE)**: See a list of the open source libraries we use.

## License

This SDK is licensed under the Apache License 2.0. See [LICENSE](LICENSE) for the full text.

## Requirements

- **Rust** 1.70 or higher (2021 edition)
- **TLS** - Uses native OS certificate store by default (configurable via `TlsConfig` trait)
- See [prerequisites](https://github.com/databricks/zerobus-sdk/blob/main/README.md#prerequisites) for Databricks workspace and credential requirements


---

For issues, questions, or contributions, please visit the [GitHub repository](https://github.com/databricks/zerobus-sdk). See the [monorepo README](https://github.com/databricks/zerobus-sdk/blob/main/README.md) for an overview of all available SDKs.
