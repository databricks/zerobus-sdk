using Databricks.Zerobus;

// Get configuration from environment.
var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");

// Create SDK instance.
await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// Configure stream options (optional).
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
    MaxIngestPayloadBytes = 4 * 1024 * 1024, // Up to 4 MiB of UTF-8 JSON per batch.
    FlushTimeout = TimeSpan.FromMinutes(2),
};

// Create JSON stream.
await using var stream = await sdk.CreateJsonStreamAsync(
    tableName,
    StreamAuth.OAuth(clientId, clientSecret),
    options);

Console.WriteLine("Ingesting batch of records...");

string[] batchRecords =
[
    """{"device_name": "sensor-001", "temp": 20, "humidity": 60}""",
    """{"device_name": "sensor-002", "temp": 21, "humidity": 61}""",
    """{"device_name": "sensor-003", "temp": 22, "humidity": 62}""",
    """{"device_name": "sensor-004", "temp": 23, "humidity": 63}""",
    """{"device_name": "sensor-005", "temp": 24, "humidity": 64}""",
];

await stream.IngestRecordsAsync(batchRecords);
Console.WriteLine($"Queued batch of {batchRecords.Length} records");

// Wait once for the entire batch to be acknowledged.
await stream.FlushAsync();
var stats = stream.GetStats();
Console.WriteLine($"Acknowledged offset {stats.LastAcknowledgedOffset}, reconnects {stats.Reconnects}");
// Explicit close reports errors before the using declaration frees the stream.
await stream.CloseAsync();
Console.WriteLine("Batch successfully acknowledged!");
