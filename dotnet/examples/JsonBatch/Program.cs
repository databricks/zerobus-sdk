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
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// Configure stream options (optional).
var ackCallback = new BatchAckCallback();
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
    FlushTimeout = TimeSpan.FromMinutes(1),
    AckCallback = ackCallback,
};

// Create JSON stream.
using var stream = sdk.CreateJsonStream(new TableProperties(tableName),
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

stream.IngestRecords(batchRecords);
Console.WriteLine($"Queued batch of {batchRecords.Length} records");

// Wait once for the entire batch to be acknowledged.
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token);

// Read a snapshot of the stream counters.
var stats = stream.GetStats();
Console.WriteLine(
    $"Stream stats: {stats.RecordsInFlight} records in flight, "
    + $"last acked offset {stats.LastAckedOffset?.ToString() ?? "none"}, {stats.Reconnects} reconnects");
if (stats.LastError is { } error)
{
    Console.WriteLine($"Last stream error: {error.Message}");
}

stream.Dispose(); // Drain pending callbacks before reading their count.
Console.WriteLine($"Flush completed; received {ackCallback.AckCount} ack callback(s) for the batch.");

sealed class BatchAckCallback : IAckCallback
{
    private long _ackCount;

    public long AckCount => Interlocked.Read(ref _ackCount);

    public void OnAck(long offset) => Interlocked.Increment(ref _ackCount);

    public void OnError(long offset, string message) =>
        Console.Error.WriteLine($"Record at offset {offset} failed: {message}");
}
