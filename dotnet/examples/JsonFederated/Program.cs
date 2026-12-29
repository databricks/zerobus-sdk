using Databricks.Zerobus;

// Get configuration from environment.
var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var idpTokenFile = Environment.GetEnvironmentVariable("IDP_TOKEN_FILE")
    ?? throw new InvalidOperationException("IDP_TOKEN_FILE not set");

// A federation policy must already be configured in Databricks.
// Optional. Unset means account federation; set means workload identity.
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID");

// The SDK calls this on its own native threads, possibly at the same time, so
// it must be thread-safe. It reads the file on every call: platforms that
// issue identity-provider tokens rotate the file before the token expires.
string IdpTokenSupplier() => File.ReadAllText(idpTokenFile).Trim();

// The async variant: run with `dotnet run -- async`. The SDK currently passes
// CancellationToken.None and blocks a native thread until the task ends.
async Task<string> IdpTokenSupplierAsync(CancellationToken cancellationToken) =>
    (await File.ReadAllTextAsync(idpTokenFile, cancellationToken)).Trim();

var useAsyncSupplier = args.Contains("async");
var auth = (useAsyncSupplier, string.IsNullOrEmpty(clientId)) switch
{
    (false, true) => StreamAuth.Federated(IdpTokenSupplier),
    (false, false) => StreamAuth.Federated(IdpTokenSupplier, clientId!),
    (true, true) => StreamAuth.Federated(IdpTokenSupplierAsync),
    (true, false) => StreamAuth.Federated(IdpTokenSupplierAsync, clientId!),
};

// Create SDK instance.
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// Create JSON stream.
using var stream = sdk.CreateJsonStream(new TableProperties(tableName), auth);

Console.WriteLine("Ingesting records...");
int failed = 0;

for (int i = 0; i < 5; i++)
{
    // Change this JSON to match the schema of your table.
    var jsonRecord = """
        {
            "device_name": "sensor-001",
            "temp": 20,
            "humidity": 60
        }
        """;

    try
    {
        long offset = stream.IngestRecord(jsonRecord);
        Console.WriteLine($"Queued record {i} at offset {offset}");
    }
    catch (ZerobusException ex)
    {
        failed++;
        Console.WriteLine($"Failed to ingest record {i}: {ex.RawMessage}");
    }
}

if (failed == 5)
{
    throw new InvalidOperationException("No records were queued");
}

Console.WriteLine("Waiting for acknowledgments...");
stream.Flush();

if (failed > 0)
{
    throw new InvalidOperationException(
        $"{5 - failed} records flushed; {failed} ingest calls failed.");
}

Console.WriteLine("All records successfully ingested and acknowledged!");
