// Simple example: JSON ingestion over TLS with optional custom CA and client certificate.
// Optimized for readability, not throughput.
//
// Optional settings (use absolute paths):
// - ZEROBUS_CA_CERT_FILE: PEM file with the CA certificates that sign the server certificate.
// - ZEROBUS_CLIENT_CERT_FILE and ZEROBUS_CLIENT_KEY_FILE: PEM files for mutual TLS. Set both or neither.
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
// An empty variable counts as not set.
var caCertFile = NullIfEmpty(Environment.GetEnvironmentVariable("ZEROBUS_CA_CERT_FILE"));
var clientCertFile = NullIfEmpty(Environment.GetEnvironmentVariable("ZEROBUS_CLIENT_CERT_FILE"));
var clientKeyFile = NullIfEmpty(Environment.GetEnvironmentVariable("ZEROBUS_CLIENT_KEY_FILE"));

if ((clientCertFile is null) != (clientKeyFile is null))
{
    throw new InvalidOperationException(
        "Set both ZEROBUS_CLIENT_CERT_FILE and ZEROBUS_CLIENT_KEY_FILE, or neither");
}

// Create SDK instance. TLS setters turn TLS on, so set them only when the files are given.
var builder = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl);

if (caCertFile is not null)
{
    builder.TlsCaCertificateFile(caCertFile);
}

if (clientCertFile is not null && clientKeyFile is not null)
{
    builder.TlsClientIdentityFiles(clientCertFile, clientKeyFile);
}

await using var sdk = builder.Build();

// Create JSON stream.
using var stream = sdk.CreateJsonStream(new TableProperties(tableName),
    StreamAuth.OAuth(clientId, clientSecret));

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
        Console.WriteLine(
            $"Failed to ingest record {i}: {ex.RawMessage} (retryable: {ex.IsRetryable})");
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

static string? NullIfEmpty(string? value) => string.IsNullOrEmpty(value) ? null : value;
