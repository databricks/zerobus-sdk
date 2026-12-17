using Databricks.Zerobus;

// Get configuration from environment.
var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var workspaceUrl = Environment.GetEnvironmentVariable("DATABRICKS_WORKSPACE_URL")
    ?? throw new InvalidOperationException("DATABRICKS_WORKSPACE_URL not set");
var clientId = Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_ID")
    ?? throw new InvalidOperationException("DATABRICKS_CLIENT_ID not set");
// With workload identity federation, read a fresh token from a file managed
// by the identity provider whenever the SDK needs to exchange credentials.
var tokenFile = Environment.GetEnvironmentVariable("DATABRICKS_OIDC_TOKEN_FILEPATH");
var auth = string.IsNullOrWhiteSpace(tokenFile)
    ? StreamAuth.OAuth(clientId, Environment.GetEnvironmentVariable("DATABRICKS_CLIENT_SECRET")
        ?? throw new InvalidOperationException("DATABRICKS_CLIENT_SECRET not set"))
    : StreamAuth.FederatedAsync(async ct => (await File.ReadAllTextAsync(tokenFile, ct)).Trim(), clientId);
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");

// Create SDK instance.
using var builder = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl);
if (Environment.GetEnvironmentVariable("ZEROBUS_CA_FILE") is { Length: > 0 } caFile)
{
    builder.TlsCaCertificateFile(caFile);
}
using var sdk = builder.Build();

// Configure stream options (optional).
var options = StreamConfigurationOptions.Default with
{
    MaxInflightRequests = 50_000,
};

// Create JSON stream.
using var stream = sdk.CreateJsonStream(
    tableName,
    auth,
    options);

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
    catch (ZerobusException ex) when (ex.IsRetryable)
    {
        failed++;
        Console.WriteLine($"Failed to ingest record {i} (retryable): {ex.RawMessage}");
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
else
{
    Console.WriteLine("All records successfully ingested and acknowledged!");
}
