using Databricks.Zerobus;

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
var schemaPath = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_SCHEMA_FILE")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_SCHEMA_FILE not set");

using var schema = ProtoSchema.FromUnityCatalogJson(await File.ReadAllTextAsync(schemaPath));
await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();
await using var stream = sdk.CreateProtoStream(new TableProperties(tableName, schema.DescriptorProto),
    StreamAuth.OAuth(clientId, clientSecret));

for (var i = 0; i < 5; i++)
{
    // Change this JSON to match the schema of your table. EncodeJson drops a
    // misspelled or extra key without an error.
    var record = """{"device_name":"sensor-001","temp":20,"humidity":60}""";
    stream.IngestRecord(schema.EncodeJson(record));
}
await stream.FlushAsync();
Console.WriteLine("All records flushed and acknowledged.");
