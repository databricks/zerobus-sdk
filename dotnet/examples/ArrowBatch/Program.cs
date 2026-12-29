using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using Apache.Arrow;
using Apache.Arrow.Types;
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

// Build the schema and one record batch. Change them to match your table.
var schema = new Schema.Builder()
    .Field(new Field("id", Int64Type.Default, nullable: false))
    .Field(new Field("name", StringType.Default, nullable: true))
    .Build();
using var recordBatch = new RecordBatch.Builder()
    .Append("id", false, col => col.Int64(b => b.AppendRange([1L, 2L])))
    .Append("name", true, col => col.String(b => b.Append("a").Append("b")))
    .Build();

// Total the SDK counters (Beta): the Arrow event counters and the errors counter. Start the
// listener before you create the stream: a stream reports the Arrow event counters only if a
// listener is enabled when it is created. The records-in-flight and stream reconnects gauges
// report only when a listener collects, which this example does not do. The callback runs on
// an SDK IO thread, so it only adds to a total and returns.
var totals = new ConcurrentDictionary<string, long>();
var enabled = new ConcurrentBag<Instrument>();
using var meterListener = new MeterListener();
meterListener.InstrumentPublished = (instrument, listener) =>
{
    if (instrument.Meter.Name == ZerobusMetrics.MeterName)
    {
        enabled.Add(instrument);
        listener.EnableMeasurementEvents(instrument);
    }
};
meterListener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
    totals.AddOrUpdate(instrument.Name, static (_, v) => v, static (_, total, v) => total + v, value));
meterListener.Start();

// Create the Arrow stream. Options are optional; this example keeps the defaults.
using var stream = await sdk.CreateArrowStreamAsync(
    new ArrowTableProperties(tableName, schema),
    StreamAuth.OAuth(clientId, clientSecret));

Console.WriteLine("Ingesting Arrow batches...");

// Ingest in a loop. Each call only queues the batch.
const int batchCount = 10;
for (var i = 0; i < batchCount; i++)
{
    stream.IngestBatch(recordBatch);
}
Console.WriteLine($"Queued {batchCount} batches");

// Arrow C Data (Beta): the SDK moves the batch buffers into the native library. Build each batch
// with the Apache.Arrow builders, which use the default native allocator. Do not use managed or
// shared buffers. A batch that fails the pre-export check throws and stays usable.
for (var i = 0; i < batchCount; i++)
{
    using var cDataBatch = new RecordBatch.Builder()
        .Append("id", false, col => col.Int64(b => b.AppendRange([1L, 2L])))
        .Append("name", true, col => col.String(b => b.Append("a").Append("b")))
        .Build();
    stream.IngestCDataBatch(cDataBatch);
}
Console.WriteLine($"Queued {batchCount} C Data batches");

// Flush once for all queued batches, IPC and C Data.
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token);
Console.WriteLine("Batches successfully acknowledged!");
foreach (var (name, total) in totals.OrderBy(t => t.Key))
    Console.WriteLine($"{name}: {total}");
await stream.CloseAsync();

// On .NET 8, disposing the listener does not disable its instruments, so disable them first.
foreach (var instrument in enabled)
    meterListener.DisableMeasurementEvents(instrument);
