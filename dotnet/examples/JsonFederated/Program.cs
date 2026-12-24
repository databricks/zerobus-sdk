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
async Task<string> IdpTokenSupplier(CancellationToken cancellationToken) =>
    (await File.ReadAllTextAsync(idpTokenFile, cancellationToken)).Trim();

// Cancel this once the streams that use `auth` are closed. After the cancel, a reconnect,
// even one during a final Flush or Close, fails instead of fetching a new token.
using var credentials = new CancellationTokenSource();
var auth = string.IsNullOrEmpty(clientId)
    ? StreamAuth.Federated(IdpTokenSupplier, credentials.Token)
    : StreamAuth.Federated(IdpTokenSupplier, clientId, credentials.Token);

// Create SDK instance.
using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    // Optional: re-mint the cached token once it has less than 2 minutes left (or half its
    // lifetime, if shorter); the default is 5 minutes. TokenCacheEnabled(false) turns the
    // cache off, so every create and recovery calls the supplier.
    .TokenRefreshBuffer(TimeSpan.FromMinutes(2))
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
stream.Close();
credentials.Cancel(); // No stream uses `auth` now.

if (failed > 0)
{
    throw new InvalidOperationException(
        $"{5 - failed} records flushed; {failed} ingest calls failed.");
}

Console.WriteLine("All records successfully ingested and acknowledged!");
