using System.Runtime.CompilerServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

/// <summary>
/// The multiplexed create checks, and the bridges a failed multiplexed create
/// releases.
/// </summary>
[TestFixture]
[NonParallelizable]
public class MultiplexedStreamCreateTests
{
    private sealed class NoopHeadersProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    // A failed multiplexed create (malformed descriptor, before any I/O)
    // releases the headers provider's handle.
    [Test]
    public void FailedMultiplexedCreate_ReleasesTheProviderHandle()
    {
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1")
            .DisableTls()
            .Build();
        var provider = FailCreatesAndForget(sdk);

        for (var i = 0; i < 10 && provider.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
        }
        Assert.That(provider.IsAlive, Is.False, "the headers provider's GCHandle was not freed");
    }

    // Kept out of line so no local keeps the provider alive.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailCreatesAndForget(ZerobusSdk sdk)
    {
        var provider = new NoopHeadersProvider();
        var auth = StreamAuth.Headers(provider);
        var options = new MultiplexedStreamOptions();
        for (var i = 0; i < 2; i++)
        {
            Assert.That(
                () => sdk.CreateProtoMultiplexedStream("catalog.schema.table", [0xff, 0xff, 0xff], auth, 2, options),
                Throws.InstanceOf<ZerobusException>());
        }
        return new WeakReference(provider);
    }

    // A create that fails its managed checks (an ordinary ack callback, a bad
    // stream count, a small budget, a null auth) throws before any native
    // call.
    [Test]
    public void RejectedMultiplexedCreate_ThrowsBeforeAnyNativeCall()
    {
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1")
            .DisableTls()
            .Build();
        var auth = StreamAuth.OAuth("id", "secret");
        var mux = new MultiplexedStreamOptions();

        var ordinary = mux with
        {
            Options = StreamConfigurationOptions.Default with { AckCallback = new NoopAckCallback() },
        };
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 2, ordinary),
            Throws.ArgumentException.With.Message.Contains("only for ordinary streams"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 0, mux),
            Throws.InstanceOf<ArgumentOutOfRangeException>().With.Message.Contains("between 1 and 64"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 65, mux),
            Throws.InstanceOf<ArgumentOutOfRangeException>().With.Message.Contains("between 1 and 64"));
        var small = mux with { Options = StreamConfigurationOptions.Default with { MaxInflightRequests = 3 } };
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 4, small),
            Throws.ArgumentException.With.Message.Contains("MaxInflightRequests (3) must be at least streamCount (4)"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", null!, 2, mux),
            Throws.ArgumentNullException);
        Assert.That(() => sdk.CreateProtoMultiplexedStream("catalog.schema.table", [], auth, 2, mux),
            Throws.ArgumentException);
        Assert.That(() => sdk.CreateJsonMultiplexedStream(null!, auth, 2, mux), Throws.ArgumentNullException);
        foreach (var blank in new[] { "", "  " })
        {
            Assert.That(() => sdk.CreateJsonMultiplexedStream(blank, auth, 2, mux),
                Throws.ArgumentException.With.Property("ParamName").EqualTo("tableName"), $"table name '{blank}'");
        }
        Assert.That(() => sdk.CreateProtoMultiplexedStream("catalog.schema.table", null!, auth, 2, mux),
            Throws.ArgumentNullException);
        // streamCount 1 passes the managed checks; the malformed descriptor then
        // fails in the native create.
        Assert.That(() => sdk.CreateProtoMultiplexedStream("catalog.schema.table", [0xff], auth, 1, mux),
            Throws.InstanceOf<ZerobusException>());

        sdk.Dispose();
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 2, mux),
            Throws.InstanceOf<ObjectDisposedException>());
    }

    private sealed class NoopAckCallback : IAckCallback
    {
        public void OnAck(long offset)
        {
        }

        public void OnError(long offset, string errorMessage)
        {
        }
    }
}
