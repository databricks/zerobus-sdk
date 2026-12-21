# JSON Examples

This directory contains examples for ingesting data using `ZerobusJsonStream`.

## Overview

`ZerobusJsonStream` provides a clean API for JSON ingestion:
- **No Protocol Buffer dependency** - Pure JSON, no schema compilation
- **Method-level generics** - Flexible typing per method call
- **Two input formats** - Objects with serializer or raw JSON strings
- **Batch support** - High-throughput batch ingestion

## Building and Running

Find the endpoint values in the [connection URL table](https://github.com/databricks/zerobus-sdk/blob/main/README.md#1-connection-urls-and-workspace-id).

```bash
cd examples
SDK_JAR=$(ls ../target/zerobus-ingest-sdk-*-jar-with-dependencies.jar | head -n 1)

# Compile
javac -d . -cp "$SDK_JAR" \
  json/SingleRecordExample.java \
  json/BatchIngestionExample.java \
  json/FederatedAuthExample.java \
  json/PatAuthExample.java \
  json/PersistentStreamExample.java

# Set environment variables
export ZEROBUS_SERVER_ENDPOINT="<your-zerobus-server-endpoint>"
export DATABRICKS_WORKSPACE_URL="<your-databricks-workspace-url>"
export ZEROBUS_TABLE_NAME="catalog.schema.table"
export DATABRICKS_CLIENT_ID="your-client-id"
export DATABRICKS_CLIENT_SECRET="your-client-secret"

# Run single record example
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.SingleRecordExample

# Run batch example
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.BatchIngestionExample

# Run the federated auth example (Entra ID instead of a Databricks OAuth secret)
export ENTRA_TENANT_ID="your-entra-tenant-id"
export ENTRA_CLIENT_ID="your-entra-app-client-id"
export ENTRA_CLIENT_SECRET="your-entra-app-client-secret"
# Optional: workload identity federation as this Databricks service principal.
# Leave unset for account-level federation.
export DATABRICKS_SP_CLIENT_ID="your-databricks-sp-client-id"
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.FederatedAuthExample

# Run the personal access token example (Private Preview; needs server-side enablement)
export DATABRICKS_TOKEN="your-personal-access-token"
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.PatAuthExample

# Run the persistent stream example. The first run creates a stream and prints its ID.
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.PersistentStreamExample
# A later run resumes the same stream with the saved ID.
export ZEROBUS_PERSISTENT_STREAM_ID="<the-printed-stream-id>"
java -cp ".:$SDK_JAR" \
  com.databricks.zerobus.examples.json.PersistentStreamExample
```

## API Overview

### Creating a JSON Stream

```java
try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .oauth(clientId, clientSecret)
        .json()
        .build()
        .join()) {
    // ingest...
}
```

With a personal access token (Private Preview; requires server-side enablement):

```java
try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .personalAccessToken(System.getenv("DATABRICKS_TOKEN"))
        .json()
        .build()
        .join()) {
    // ingest...
}
```

For custom authentication, supply a `HeadersProvider` that returns the headers your endpoint
needs, such as the authorization and table name headers:

```java
HeadersProvider provider = () -> {
    Map<String, String> headers = new HashMap<>();
    headers.put("authorization", "Bearer " + fetchToken());
    headers.put("x-databricks-zerobus-table-name", tableName);
    return headers;
};

try (ZerobusJsonStream stream = sdk.streamBuilder()
        .table(tableName)
        .headersProvider(provider)
        .json()
        .build()
        .join()) {
    // ingest...
}
```

### Single Record Ingestion

```java
// Method 1: Raw JSON string
stream.ingestRecordOffset("{\"device_name\": \"sensor-1\", \"temp\": 25}");

// Method 2: Object with serializer (Gson, Jackson, or custom)
Map<String, Object> data = new HashMap<>();
data.put("device_name", "sensor-1");
data.put("temp", 25);
stream.ingestRecordOffset(data, gson::toJson);

stream.flush();
```

### Batch Ingestion

```java
// Method 1: List of JSON strings
List<String> jsonBatch = Arrays.asList(
    "{\"device_name\": \"s1\", \"temp\": 20}",
    "{\"device_name\": \"s2\", \"temp\": 21}"
);
stream.ingestRecordsOffset(jsonBatch);

// Method 2: List of objects with serializer
List<Map<String, Object>> objectBatch = ...;
stream.ingestRecordsOffset(objectBatch, gson::toJson);

stream.flush();
```

### Getting Unacknowledged Records

```java
// As JSON strings
List<String> unackedJson = stream.getUnackedRecords();

// As deserialized objects
List<MyData> unackedObjects = stream.getUnackedRecords(json -> gson.fromJson(json, MyData.class));
```

## Examples

### SingleRecordExample

Demonstrates both single-record ingestion methods plus recreateStream:
1. **Object with serializer** - 10 records, then flush
2. **String directly** - 10 records, then flush
3. **RecreateStream demo** - 3 records

**Total: 23 records**

### BatchIngestionExample

Demonstrates both batch ingestion methods plus recreateStream:
1. **Batch of objects** - 11 batches × 10 records = 110 records
2. **Batch of strings** - 11 batches × 10 records = 110 records
3. **RecreateStream demo** - 5 records

**Total: 225 records**

### FederatedAuthExample

Authenticates with an Entra ID token instead of a Databricks OAuth secret, then ingests 100 records and flushes once:

1. **Token supplier** - Requests an Entra ID token with the client credentials grant. The SDK calls it only when it must mint or refresh the exchanged Databricks token.
2. **Mode selection** - `FederatedToken.accountLevel(...)`, or `FederatedToken.workloadIdentity(..., spClientId)` when `DATABRICKS_SP_CLIENT_ID` is set.

See [External-IdP federation](../../README.md#external-idp-federation-eg-entra-id) in the SDK README.

### PatAuthExample

Authenticates with a Databricks personal access token (Private Preview; requires server-side enablement) read from `DATABRICKS_TOKEN`, then ingests 100 records and flushes once. The PAT must have the `zerobus` API scope in the workspace that the Zerobus endpoint belongs to. The SDK never refreshes it, so an expired or revoked token makes stream creation and recovery fail with `NonRetriableException`.

See [Personal access token](../../README.md#personal-access-token-private-preview) in the SDK README.

### PersistentStreamExample

Creates a persistent (Eos) stream, or resumes one when `ZEROBUS_PERSISTENT_STREAM_ID` is set. Then it ingests 100 records and flushes once:

1. **First run** - `build()` opens a new stream. The example prints the stream ID. Save it.
2. **Later runs** - `resume(streamId)` reconnects to the same stream and prints the resume watermark, which is the last offset the server committed. The example sends only the records after the watermark, so it does not write a record twice.

Set `ZEROBUS_OFFSET_ID_SEED` on the first run to start the new stream at that offset instead of 0. The SDK applies the seed only to the create, so a resume does not use it. Keep the variable set to the same value on later runs: the example numbers its records from the seed, so a resume that has no committed record yet still starts at the seed. An empty value counts as unset.

Closing the stream ends this connection only. The stream stays available to resume. See [Persistent Streams](../../README.md#persistent-streams-in-development) in the SDK README.

## Using JSON Libraries

### With Gson

```java
import com.google.gson.Gson;

Gson gson = new Gson();

// Single record
stream.ingestRecordOffset(myObject, gson::toJson);

// Batch
stream.ingestRecordsOffset(objectList, gson::toJson);

// Deserialize unacked
stream.getUnackedRecords(json -> gson.fromJson(json, MyClass.class));
```

### With Jackson

```java
import com.fasterxml.jackson.databind.ObjectMapper;

ObjectMapper mapper = new ObjectMapper();

stream.ingestRecordOffset(myObject, obj -> {
    try {
        return mapper.writeValueAsString(obj);
    } catch (JsonProcessingException e) {
        throw new RuntimeException(e);
    }
});
```

## When to Use JSON

| Use Case | Recommended |
|----------|-------------|
| Rapid prototyping | JSON |
| Data already in JSON format | JSON |
| Schema changes frequently | JSON |
| Production with stable schema | Proto |
| Maximum performance needed | Proto |
| Type safety required | Proto |
