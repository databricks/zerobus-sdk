# JSON Examples

This directory contains examples demonstrating JSON-based data ingestion into Databricks Delta tables using the Zerobus TypeScript SDK.

## Overview

JSON examples are recommended for getting started - they're simpler and don't require schema generation.

**Features:**
- No schema generation required
- Easy to understand and modify
- Great for quick prototyping

**Available examples:**
- **`single.ts`** - Ingest records one at a time using `ingestRecordOffset()` / `ingestRecord()`
- **`batch.ts`** - Ingest multiple records at once using `ingestRecordsOffset()` / `ingestRecords()`
- **`pat.ts`** *(Private Preview)* - Authenticate with a personal access token using `createStreamWithPersonalAccessToken()`
- **`headers_callback.ts`** - Authenticate with custom headers from an async `getHeadersCallback` passed to `createStream()`
- **`recovery.ts`** - The `ingestWithRecovery()` pattern: ingest, `flush()`, and recover a failed stream with `recreateStream()`, classifying failures by `isRetryable`. A pattern to copy rather than a runnable script (a real server cannot be failed on demand); verified end-to-end against a mock gRPC server in `test/recovery.test.ts`.
- **`unary.ts`** - Send one batch in one request with `createUnaryClient()` and `ingestRecords()`, without opening a stream

## Two Ways to Pass Data

The SDK supports two approaches for passing JSON data:

| Approach | Type | Description |
|----------|------|-------------|
| **Auto-serializing** | Plain object | Pass JavaScript object; SDK calls `JSON.stringify()` |
| **Pre-serialized** | String | Pass pre-built JSON string directly |

**When to use each:**
- **Plain object** - Most convenient; SDK handles serialization
- **Pre-serialized string** - When you have JSON strings from external sources

## Single-Record Example

### Running the Example

1. Set environment variables (see [Prerequisites](../README.md#prerequisites))

2. Run the example:
   ```bash
   npm run example:json:single
   ```

**Expected output:**
```
JSON Single-Record Ingestion Example
============================================================
Stream created

=== Offset-based API (Recommended) ===
[Auto-serializing] Record sent with offset ID: 0
[Auto-serializing] Record acknowledged with offset ID: 0
[Pre-serialized] Record sent with offset ID: 1
[Pre-serialized] Record acknowledged with offset ID: 1

[High-throughput] Sending 10 records...
[High-throughput] All 10 records acknowledged (last offset: 11)

=== Future-based API (Deprecated) ===
[Auto-serializing] Record acknowledged with offset ID: 12
[Pre-serialized] Record acknowledged with offset ID: 13
Stream closed successfully
```

### Code Highlights

**Offset-based API (Recommended):**

```typescript
// Queue records, then wait once. Immediate waitForOffset after a single ingest
// is valid for low-volume strict confirmation, not the default bulk pattern.
const records = [
    { device_name: 'sensor-001', temp: 22, humidity: 65 },
    { device_name: 'sensor-002', temp: 24, humidity: 70 }
];
for (const record of records) {
    await stream.ingestRecordOffset(record);
}
await stream.flush();
```

**Future-based API (Deprecated):**

```typescript
// Blocks until acknowledged
const offset = await stream.ingestRecord(record);
```

**Key configuration for JSON:**
```typescript
const options: StreamConfigurationOptions = {
    recordType: RecordType.Json,  // Important!
    // ...
};
```

## Batch Example

### Running the Example

1. Set environment variables (see [Prerequisites](../README.md#prerequisites))

2. Run the example:
   ```bash
   npm run example:json:batch
   ```

**Expected output:**
```
JSON Batch Ingestion Example
============================================================
Stream created

=== Offset-based API (Recommended) ===
[Auto-serializing] Batch of 3 records queued with offset ID: 0
[Pre-serialized] Batch of 3 records queued with offset ID: 1

[Large batch] Queueing batch of 100 records...
[Large batch] 100 records queued with offset ID: 2
All offset-API batches acknowledged
[Empty batch] Returns: null

=== Future-based API (Deprecated) ===
[Auto-serializing] Batch acknowledged with offset ID: 3
[Pre-serialized] Batch acknowledged with offset ID: 4
Stream closed successfully
```

### Code Highlights

**Offset-based API (Recommended):**

```typescript
// 1. Auto-serializing: array of objects
const objectBatch = [
    { device_name: 'sensor-001', temp: 22, humidity: 65 },
    { device_name: 'sensor-002', temp: 23, humidity: 67 },
    { device_name: 'sensor-003', temp: 24, humidity: 69 }
];
const objectBatchOffset = await stream.ingestRecordsOffset(objectBatch);

// 2. Pre-serialized: array of JSON strings
const stringBatch = [
    JSON.stringify({ device_name: 'sensor-004', temp: 25, humidity: 71 }),
    JSON.stringify({ device_name: 'sensor-005', temp: 26, humidity: 73 })
];
const stringBatchOffset = await stream.ingestRecordsOffset(stringBatch);

await stream.flush();
```

**Batch semantics:**
- **All-or-nothing**: The entire batch succeeds or fails as a unit
- **Single acknowledgment**: One offset ID for the whole batch
- **Empty batches**: Returns `null` (no-op)

## Personal Access Token Example (Private Preview)

PAT authentication for Zerobus requires server-side enablement and the `pat-auth` Cargo
feature. Published packages include it; for source builds, see the
[PAT build instructions](../../README.md#personal-access-token-private-preview).

### Running the Example

1. Set `ZEROBUS_SERVER_ENDPOINT`, `DATABRICKS_WORKSPACE_URL`, and `ZEROBUS_TABLE_NAME`
   (see [Prerequisites](../README.md#prerequisites)), plus `DATABRICKS_TOKEN`: a personal
   access token created with the `zerobus` API scope in the workspace that the Zerobus
   endpoint belongs to. The client ID and secret are not needed. The user who owns the PAT
   needs the same Unity Catalog grants on the table as the service principal
   (`USE CATALOG`, `USE SCHEMA`, `SELECT`, `MODIFY`).

2. Run the example:
   ```bash
   npm run example:json:pat
   ```

**Expected output:**
```
JSON Ingestion Example (personal access token)
============================================================
Stream created for catalog.schema.air_quality
Ingested and acknowledged 100 records
Stream closed
```

### Code Highlights

```typescript
const stream = await sdk.createStreamWithPersonalAccessToken(
    tableProperties,
    process.env.DATABRICKS_TOKEN!,
    options
);
for (const record of records) {
    await stream.ingestRecordOffset(record);
}
await stream.flush();
```

The SDK sends the token as a bearer token and does not refresh it: once it expires or is
revoked, creating or recovering a stream fails. Arrow Flight streams do not support PAT
authentication yet.

## Headers Callback Example

Pass a headers provider to `createStream()` to supply the authentication headers yourself.
This example's callback is async and sends a personal access token as a bearer token, so
it needs the same server-side enablement as the
[personal access token example](#personal-access-token-example-private-preview).

### Running the Example

1. Set `ZEROBUS_SERVER_ENDPOINT`, `DATABRICKS_WORKSPACE_URL`, `ZEROBUS_TABLE_NAME`, and
   `DATABRICKS_TOKEN`, as for the personal access token example.

2. Run the example:
   ```bash
   npm run example:json:headers
   ```

**Expected output:**
```
JSON Ingestion Example (headers callback)
============================================================
Stream created for catalog.schema.air_quality
Ingested and acknowledged 100 records
Stream closed
```

### Code Highlights

```typescript
const stream = await sdk.createStream(tableProperties, '', '', options, {
    getHeadersCallback: async () => [
        ['authorization', `Bearer ${await loadToken()}`],
        ['x-databricks-zerobus-table-name', TABLE_NAME]
    ]
});
for (const record of records) {
    await stream.ingestRecordOffset(record);
}
await stream.flush();
```

The SDK calls the callback once, when the stream is created, and waits for it with no time
limit. A callback that fetches a token over the network needs its own timeout, for example
`fetch(url, { signal: AbortSignal.timeout(10_000) })`. The SDK does not refresh the headers.

## Unary Example

A unary client sends each batch in one request and returns once the batch is durable,
without opening a stream. There is no `flush()` and no `close()`. Use it for sparse
traffic, such as a few batches per minute; use a stream for continuous ingestion.

### Running the Example

1. Set environment variables (see [Prerequisites](../README.md#prerequisites))

2. Run the example:
   ```bash
   npm run example:json:unary
   ```

**Expected output:**
```
JSON Unary Ingestion Example
============================================================
Unary client created
Batch of 3 records is durable
```

### Code Highlights

```typescript
// Create the client once per table; the connection opens on the first call.
const client = await sdk.createUnaryClient(TABLE_NAME, {
    oauth: { clientId: CLIENT_ID, clientSecret: CLIENT_SECRET }
});

// One call for the whole batch; it resolves once all records are durable.
await client.ingestRecords(batch);
```

**Unary semantics:**
- **All-or-nothing**: one invalid record rejects the whole batch
- **Records**: one JSON object per record, as a plain object or a JSON object string;
  Buffers and protobuf messages are rejected
- **Duplicates**: with retries on (the default), a retried batch can be written more than
  once if an earlier attempt reached the server

## Adapting for Your Custom Table

JSON examples require no schema generation. Simply modify the object structure to match your table:

```typescript
interface YourData {
    your_field_1: string;
    your_field_2: number;
    your_field_3: boolean;
}

const record: YourData = {
    your_field_1: 'value',
    your_field_2: 123,
    your_field_3: true
};

await stream.ingestRecordOffset(record);
```
