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
using (var stream = await sdk.CreateJsonMultiplexedStreamAsync(
    new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret), 4,
    new MultiplexedStreamOptions { AckCallback = callback }))
{
    // At most 32 async ingests are outstanding. Each ingest is awaited only through
    // the task list, and the flush runs once after the loop.
    using var limit = new SemaphoreSlim(32);
    var pending = new List<Task>();
    for (var i = 0; i < 5; i++)
    {
        await limit.WaitAsync();
        // Change this JSON to match your table.
        pending.Add(IngestAsync("""{"device_name":"sensor-001","temp":20,"humidity":60}"""));
    }
    await Task.WhenAll(pending);
    await stream.FlushAsync();
    stream.Close();

    async Task IngestAsync(string record)
    {
        try { await stream.IngestRecordAsync(record); }
        finally { limit.Release(); }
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
