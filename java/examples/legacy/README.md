# Legacy Examples

This directory contains examples using the deprecated `ZerobusStream<T>` class.

## Overview

`ZerobusStream<T>` is the original stream class with:
- **Class-level generics** - Fixed type at stream creation
- **Future-based API** - Returns `CompletableFuture<Void>`
- **No batch support** - Single record ingestion only

**Status: Deprecated** - Use `ZerobusProtoStream` or `ZerobusJsonStream` instead.

## Building and Running

Find the endpoint values in the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

```bash
cd examples
SDK_JAR=$(ls ../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar | head -n 1)

# Generate AirQualityProto.java from the proto schema (not checked in)
protoc --java_out=proto proto/air_quality.proto

# Compile
javac -d . -cp "$SDK_JAR" \
  proto/com/databricks/zerobus/examples/proto/AirQualityProto.java \
  legacy/LegacyStreamExample.java

# Set environment variables
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="catalog.schema.table"
export DATABRICKS_CLIENT_ID="your-client-id"
export DATABRICKS_CLIENT_SECRET="your-client-secret"

# Run
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.legacy.LegacyStreamExample
```

## API Overview

### Creating a Legacy Stream

```java
TableProperties<AirQuality> tableProperties = new TableProperties<>(
    tableName,
    AirQuality.getDefaultInstance()
);

@SuppressWarnings("deprecation")
ZerobusStream<AirQuality> stream = sdk.createStream(
    tableProperties,
    clientId,
    clientSecret
).join();
```

### Ingesting Records

```java
// Future-based API - blocks until acknowledged
stream.ingestRecord(record).join();
```

## Migration Guide

### Before (ZerobusStream)

```java
ZerobusStream<AirQuality> stream = sdk.createStream(
    tableProperties, clientId, clientSecret
).join();

// Blocks on each record
stream.ingestRecord(record).join();
```

### After (ZerobusProtoStream)

```java
try (ZerobusProtoStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .compiledProto(AirQuality.getDescriptor().toProto())
        .build()
        .join()) {
    for (AirQuality record : records) {
        stream.ingestRecordOffset(record);
    }
    stream.flush();

    stream.ingestRecordsOffset(records);
    stream.flush();
}
```

## Why Migrate?

| Feature | ZerobusStream | ZerobusProtoStream |
|---------|---------------|-------------------|
| Generics | Class-level (fixed) | Method-level (flexible) |
| Return Type | `CompletableFuture` | `long` offset |
| Batch Support | No | Yes |
| Overhead | Higher (Future allocation) | Lower (primitive return) |
| Status | Deprecated | **Recommended** |

## LegacyStreamExample

Demonstrates the Future-based API plus recreateStream:
- Creates stream with `TableProperties`
- Ingests 11 records using future-based API: 1 single record joined, then 10 records in a loop joined once with `CompletableFuture.allOf`
- Demonstrates `getUnackedRecords()` (returns empty due to type erasure)
- Demonstrates `recreateStream()` with 3 additional records

**Total: 14 records**
