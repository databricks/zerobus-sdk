// Simple example: JSON ingestion with an async headers provider. Optimized for readability, not throughput.
//
// The provider reads a bearer token from a file on each call, for example a token that
// another process refreshes. Set ZEROBUS_TOKEN_FILE to the path of that file. The
// refresher must replace the file atomically (write a temp file, then rename it over
// this path), so a read never sees a partial token.
using Databricks.Zerobus;

// Get configuration from environment.
var serverEndpoint = Environment.GetEnvironmentVariable("ZEROBUS_SERVER_ENDPOINT")
    ?? throw new InvalidOperationException("ZEROBUS_SERVER_ENDPOINT not set");
var tableName = Environment.GetEnvironmentVariable("ZEROBUS_TABLE_NAME")
    ?? throw new InvalidOperationException("ZEROBUS_TABLE_NAME not set");
var tokenFile = Environment.GetEnvironmentVariable("ZEROBUS_TOKEN_FILE")
    ?? throw new InvalidOperationException("ZEROBUS_TOKEN_FILE not set");

// Create SDK instance. A headers provider does not use the workspace URL.
await using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .Build();

// Create JSON stream.
using var stream = await sdk.CreateJsonStreamAsync(
    new TableProperties(tableName),
    StreamAuth.Headers(new FileTokenHeadersProvider(tokenFile, tableName)));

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
        long offset = await stream.IngestRecordAsync(jsonRecord);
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
await stream.FlushAsync();

if (failed > 0)
{
    throw new InvalidOperationException(
        $"{5 - failed} records flushed; {failed} ingest calls failed.");
}
else
{
    Console.WriteLine("All records successfully ingested and acknowledged!");
}

// Reads the token asynchronously. The SDK calls GetHeadersAsync when it connects or
// reconnects, so a refreshed token in the file is used on the next connection.
sealed class FileTokenHeadersProvider(string tokenFile, string tableName) : IHeadersProvider
{
    // Not called by the SDK when GetHeadersAsync is overridden.
    public IDictionary<string, string> GetHeaders() =>
        GetHeadersAsync().AsTask().GetAwaiter().GetResult();

    public async ValueTask<IDictionary<string, string>> GetHeadersAsync(
        CancellationToken cancellationToken = default)
    {
        // The SDK passes the token given to StreamAuth.Headers(provider, cancellationToken), or
        // none with StreamAuth.Headers(provider), so bound the read here.
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        string token;
        try
        {
            token = (await File.ReadAllTextAsync(tokenFile, timeout.Token).ConfigureAwait(false)).Trim();
        }
        catch (IOException ex) when (ex is not FileNotFoundException and not DirectoryNotFoundException)
        {
            // For example, another process holds the file open; let the SDK retry.
            // A missing file is a configuration error and is not retried.
            throw new ZerobusException($"Could not read the token file: {ex.Message}", isRetryable: true);
        }
        return new Dictionary<string, string>
        {
            ["authorization"] = "Bearer " + token,
            ["x-databricks-zerobus-table-name"] = tableName,
            // A "-bin" key sends binary metadata: put the bytes in base64.
            ["x-example-context-bin"] = Convert.ToBase64String(new byte[] { 0x00, 0xff }),
        };
    }
}
