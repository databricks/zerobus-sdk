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

// The example reads Arrow IPC bytes from files, so it needs no Arrow library.
// The schema file holds an IPC stream with the schema only. The batch file holds
// an IPC stream with one record batch that matches that schema.
// Use pyarrow's pa.ipc.new_stream: schema only for the schema file, schema + one batch for the batch file.
var schemaPath = Environment.GetEnvironmentVariable("ZEROBUS_ARROW_SCHEMA_IPC_FILE")
    ?? throw new InvalidOperationException("ZEROBUS_ARROW_SCHEMA_IPC_FILE not set");
var batchPath = Environment.GetEnvironmentVariable("ZEROBUS_ARROW_BATCH_IPC_FILE")
    ?? throw new InvalidOperationException("ZEROBUS_ARROW_BATCH_IPC_FILE not set");

var schemaIpc = await File.ReadAllBytesAsync(schemaPath);
var batchIpc = await File.ReadAllBytesAsync(batchPath);

// Create SDK instance.
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// Create the Arrow stream. Options are optional; this example keeps the defaults.
using var stream = await sdk.CreateArrowStreamAsync(
    new ArrowTableProperties(tableName, schemaIpc),
    StreamAuth.OAuth(clientId, clientSecret));

Console.WriteLine("Ingesting Arrow batches...");

// Ingest in a loop. Each call only queues the batch.
const int batchCount = 10;
for (var i = 0; i < batchCount; i++)
{
    stream.IngestIpcBatch(batchIpc);
}
Console.WriteLine($"Queued {batchCount} batches");

// Flush once for all queued batches.
using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
await stream.FlushAsync(cts.Token);
Console.WriteLine("Batches successfully acknowledged!");
await stream.CloseAsync();
