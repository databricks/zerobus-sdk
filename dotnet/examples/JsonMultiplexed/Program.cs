using System.Collections.Concurrent;
using Databricks.Zerobus;

var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set");

await using var sdk = ZerobusSdk.CreateBuilder().Endpoint(serverEndpoint).UnityCatalogUrl(workspaceUrl).Build();
var callback = new RecordingCallback();
await using (var stream = await sdk.CreateJsonMultiplexedStreamAsync(
    new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret), 4,
    new MultiplexedStreamOptions { AckCallback = callback }))
{
    // Await pending ingests in batches of 32 so the list stays small.
    var pending = new List<(string Record, Task Task)>();
    var failed = new List<string>();
    for (var i = 0; i < 5; i++)
    {
        // Change this JSON to match your table.
        var record = """{"device_name":"sensor-001","temp":20,"humidity":60}""";
        pending.Add((record, stream.IngestRecordAsync(record)));
        if (pending.Count == 32)
            await DrainAsync();
    }
    await DrainAsync();
    // A failed ingest queued nothing, so it is not in GetUnackedRecordsAsync(); resend it on a new stream.
    foreach (var record in failed)
        Console.WriteLine($"Ingest failed: {record}");
    await stream.FlushAsync();
    await stream.CloseAsync();

    async Task DrainAsync()
    {
        foreach (var (record, task) in pending)
        {
            try { await task; }
            catch (Exception) { failed.Add(record); }
        }
        pending.Clear();
    }
}
Console.WriteLine($"Acknowledgments received: {callback.Acknowledgments}");
foreach (var (id, message) in callback.Errors)
    Console.WriteLine($"Message {id}: {message}");
if (!callback.Errors.IsEmpty)
    Environment.Exit(1);

// A callback can run concurrently on different sub-streams.
sealed class RecordingCallback : IMultiplexedAckCallback
{
    private int _acknowledgments;

    // A count, not a queue: the ID list is unbounded for long runs.
    public int Acknowledgments => _acknowledgments;
    public ConcurrentQueue<(long Id, string Message)> Errors { get; } = new();
    public void OnAck(long messageId) => Interlocked.Increment(ref _acknowledgments);
    public void OnError(long messageId, string message) => Errors.Enqueue((messageId, message));
}
