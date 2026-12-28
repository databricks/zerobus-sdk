using System.Diagnostics.Metrics;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

// These tests need no mock server. They use an endpoint that refuses connections, or
// inputs that the native library rejects before it sends anything.
[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class ArrowStreamIntegrationTests
{
    // Arrow IPC stream with one int64 column "id" and one string column "message", schema only.
    private const string SchemaIpcBase64 =
        "/////6gAAAAQAAAAAAAKAAwABgAFAAgACgAAAAABBAAMAAAACAAIAAAABAAIAAAABAAAAAIAAABEAAAABAAAANT///8AAAEFEAAAABwAAAAEAAAAAAAAAAcAAABtZXNzYWdlAAQABAAEAAAAEAAUAAgABgAHAAwAAAAQABAAAAAAAAECEAAAABwAAAAEAAAAAAAAAAIAAABpZAAACAAMAAgABwAIAAAAAAAAAUAAAAD/////AAAAAA==";

    private static readonly byte[] SchemaIpc = Convert.FromBase64String(SchemaIpcBase64);

    private const string UnreachableEndpoint = "http://127.0.0.1:1";

    private const string TableName = "test_catalog.test_schema.test_table";

    [Test]
    public void CreateArrowStream_InvalidInput_IsRejected(
        [Values] bool useAsync, [Values] bool usePat)
    {
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(UnreachableEndpoint).DisableTls().Build();
        var table = new ArrowTableProperties(TableName, usePat ? SchemaIpc : new byte[] { 1, 2, 3 });
        var auth = usePat ? StreamAuth.PersonalAccessToken("test-token-not-sent") : StreamAuth.Headers(new StaticHeadersProvider());
        var options = new ArrowStreamConfigurationOptions { CreateRetries = 0 };
        ZerobusException? ex;
        if (useAsync)
            ex = Assert.ThrowsAsync<ZerobusException>(async () => await sdk.CreateArrowStreamAsync(table, auth, options));
        else
            ex = Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(table, auth, options));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(usePat
            ? "CStreamAuthKind_PAT is not supported for Arrow streams" : "Failed to parse Arrow IPC schema"));
        Assert.That(ex.Message, Does.Not.Contain("test-token-not-sent"));
    }

    [Test]
    public void CreateArrowStream_ZeroMaxInflightBatches_IsRejectedByNative()
    {
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(UnreachableEndpoint).DisableTls().Build();
        var ex = Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(
            new ArrowTableProperties(TableName, SchemaIpc), StreamAuth.OAuth("id", "secret"),
            new ArrowStreamConfigurationOptions { MaxInflightBatches = 0, CreateRetries = 0 }));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.RawMessage, Is.EqualTo("Invalid argument: max_inflight_batches must be greater than 0."));
    }

#if DEBUG
    [Test]
    public void CreateArrowStream_NativeRejection_ReleasesStatsRecorder(
        [Values] bool useAsync, [Values] bool zeroInflight)
    {
        // A table name of its own, so parallel tests do not change the counts.
        var tableName = $"test_catalog.test_schema.stats_{Guid.NewGuid():N}";
        // Disposing a MeterListener leaves its instruments enabled, so they are disabled explicitly.
        var enabled = new List<Instrument>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name != ZerobusMetrics.MeterName)
                return;
            enabled.Add(instrument);
            l.EnableMeasurementEvents(instrument);
        };
        listener.Start();
        try
        {
            RunRejectedCreate(tableName, useAsync, zeroInflight);
        }
        finally
        {
            foreach (var instrument in enabled)
                listener.DisableMeasurementEvents(instrument);
        }
    }

    private static void RunRejectedCreate(string tableName, bool useAsync, bool zeroInflight)
    {
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(UnreachableEndpoint).DisableTls().Build();
        // Both inputs are rejected by the native create, after the recorder exists.
        var table = new ArrowTableProperties(tableName, zeroInflight ? SchemaIpc : new byte[] { 1, 2, 3 });
        var auth = StreamAuth.Headers(new StaticHeadersProvider());
        var options = new ArrowStreamConfigurationOptions { CreateRetries = 0, MaxInflightBatches = zeroInflight ? 0 : null };
        if (useAsync)
            Assert.ThrowsAsync<ZerobusException>(async () => await sdk.CreateArrowStreamAsync(table, auth, options));
        else
            Assert.Throws<ZerobusException>(() => sdk.CreateArrowStream(table, auth, options));

        Assert.That(StreamStatRecorder.CreatedCountForTests(tableName), Is.EqualTo(1), "the create made no recorder");
        // The async path releases in a continuation of the native task, so allow it to run.
        Assert.That(() => StreamStatRecorder.LiveCountForTests(tableName), Is.Zero.After(5000, 10));
    }
#endif

    private sealed class StaticHeadersProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>
        {
            ["authorization"] = "Bearer test-token",
        };
    }
}
