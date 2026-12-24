using Apache.Arrow;
using Apache.Arrow.Types;
using Databricks.Zerobus;

var endpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
var clientSecret = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set");

var schema = new Schema.Builder().Field(f => f.Name("id").DataType(Int64Type.Default).Nullable(false)).Build();
using var sdk = ZerobusSdk.CreateBuilder().Endpoint(endpoint).UnityCatalogUrl(workspaceUrl).Build();
using var stream = sdk.CreateArrowStream(tableName, schema, StreamAuth.OAuth(clientId, clientSecret));
for (int i = 0; i < 10; i++)
{
    using var batch = new RecordBatch(schema, [new Int64Array.Builder().Append(i).Build()], 1);
    stream.IngestBatch(batch);
}
stream.Flush();
Console.WriteLine("Batches acknowledged.");
