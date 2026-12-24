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

// Flush once for all queued batches.
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token);
Console.WriteLine("Batches successfully acknowledged!");
await stream.CloseAsync();
