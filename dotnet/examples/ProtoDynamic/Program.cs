using Databricks.Zerobus;

static string Required(string name) =>
    Environment.GetEnvironmentVariable(name) ?? throw new InvalidOperationException($"{name} is required");

var endpoint = Required("ZEROBUS_SERVER_ENDPOINT");
var workspaceUrl = Required("DATABRICKS_WORKSPACE_URL");
var tableName = Required("ZEROBUS_TABLE_NAME");
var clientId = Required("DATABRICKS_CLIENT_ID");
var clientSecret = Required("DATABRICKS_CLIENT_SECRET");

// The target table has an id BIGINT column. Fetch the descriptor once for the stream.
using var schema = await ProtoSchema.FetchAsync(workspaceUrl, tableName, clientId, clientSecret);
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(endpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();
await using var stream = await sdk.CreateProtoStreamAsync(
    new TableProperties(tableName, schema.DescriptorProto), StreamAuth.OAuth(clientId, clientSecret));

for (int id = 1; id <= 5; id++)
    stream.IngestRecord(schema.EncodeJson($$"""{"id":{{id}}}"""));
await stream.FlushAsync();
await stream.CloseAsync();
Console.WriteLine("Acknowledged five protobuf records.");
