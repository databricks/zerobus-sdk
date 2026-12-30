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

using var sdk = ZerobusSdk.CreateBuilder().Endpoint(serverEndpoint).UnityCatalogUrl(workspaceUrl).Build();
using var stream = sdk.CreateJsonMultiplexedStream(
    new TableProperties(tableName), StreamAuth.OAuth(clientId, clientSecret), 4);

for (var i = 0; i < 5; i++)
{
    // Change this JSON to match your table.
    stream.IngestRecord("""{"device_name":"sensor-001","temp":20,"humidity":60}""");
}
stream.Flush();
Console.WriteLine("All records acknowledged.");
