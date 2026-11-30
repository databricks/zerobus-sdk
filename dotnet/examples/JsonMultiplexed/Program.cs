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

using var sdk = ZerobusSdk.CreateBuilder()
    .Endpoint(serverEndpoint)
    .UnityCatalogUrl(workspaceUrl)
    .Build();

// A multiplexed stream (Beta) opens several sub-streams to one table and sends
// each ingest call to the next one, round-robin.
var stream = sdk.CreateJsonMultiplexedStream(
    tableName,
    StreamAuth.OAuth(clientId, clientSecret),
    streamCount: 4);

string[]? failedBatch = null;
var failed = false;
try
{
    // Send at least one batch per sub-stream, so every sub-stream carries load.
    for (int batch = 0; batch < 8; batch++)
    {
        var records = new string[25];
        for (int i = 0; i < records.Length; i++)
        {
            // Change this JSON to match the schema of your table.
            records[i] = $$"""{"device_name": "sensor-{{batch * 25 + i}}", "temp": 20, "humidity": 60}""";
        }
        failedBatch = records;
        stream.IngestRecords(records); // queue only — no per-batch wait
        failedBatch = null;
    }
    stream.Flush();
    stream.Close();
}
catch (ZerobusException ex)
{
    failed = true;
    Console.WriteLine($"Stream failed: {ex.RawMessage}");
    // The batch whose ingest call failed was not queued. It can succeed on a
    // new stream only if this stream failed or the error is retryable;
    // otherwise the batch itself was rejected (for example, a record that does
    // not match the table).
    var retryBatch = failedBatch is not null && (ex.IsRetryable || stream.IsClosed()) ? failedBatch : null;
    if (failedBatch is not null && retryBatch is null)
        Console.WriteLine($"Batch rejected: {failedBatch.Length} records not sent.");
    try
    {
        // GetUnackedRecords first closes a stream that is still open (for
        // example, after a flush timeout), so it returns every record that was
        // not acknowledged.
        var resend = new List<string>(stream.GetUnackedRecords());
        if (retryBatch is not null)
            resend.AddRange(retryBatch);
        Console.WriteLine($"{resend.Count} records to send again on a new stream.");
    }
    catch (ZerobusException recoveryError)
    {
        Console.WriteLine($"Could not read the unacknowledged records: {recoveryError.RawMessage}");
    }
}
finally
{
    // Dispose on every path. After a failure it rethrows the close error,
    // the failure already reported above.
    try
    {
        stream.Dispose();
    }
    catch (ZerobusException) when (failed)
    {
    }
}

if (failed)
    return 1;
Console.WriteLine("All batches acknowledged.");
return 0;
