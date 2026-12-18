using System.Runtime.CompilerServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

/// <summary>
/// The multiplexed create checks, and the bridges a failed multiplexed create
/// releases (the headers provider's handle and the ack entry).
/// </summary>
/// <remarks>
/// <see cref="MultiplexedAckCallbackRegistry.Count"/> is process-wide, so
/// these tests don't run in parallel with each other.
/// </remarks>
[TestFixture]
[NonParallelizable]
public class MultiplexedStreamCreateTests
{
    private sealed class NoopHeadersProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }

    // An ack callback that only has to exist.
    private sealed class NoopMuxCallback : IMultiplexedAckCallback
    {
        public void OnAck(long messageId)
        {
        }

        public void OnError(long messageId, string errorMessage)
        {
        }
    }

    // A failed multiplexed create frees its ack entry through the FFI's free
    // hook and releases the headers provider's handle, on both auth paths: a
    // malformed descriptor (before any I/O), and an async create whose task
    // fails to connect (inTask).
    [TestCase(false, false, false)]
    [TestCase(false, true, false)]
    [TestCase(true, false, false)]
    [TestCase(true, true, false)]
    [TestCase(false, true, true)]
    [TestCase(true, true, true)]
    public void FailedMultiplexedCreate_ReleasesBridges(bool headers, bool async, bool inTask)
    {
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1")
            .DisableTls()
            .Build();
        var baseline = MultiplexedAckCallbackRegistry.Count;

        var provider = FailCreatesAndForget(sdk, headers, async, inTask);
        // The FFI frees the ack user data on every path, possibly after the
        // create returned.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (MultiplexedAckCallbackRegistry.Count != baseline && DateTime.UtcNow < deadline)
            Thread.Sleep(10);
        Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline), "mux ack entry");

        if (headers)
        {
            for (var i = 0; i < 10 && provider.IsAlive; i++)
            {
                GC.Collect();
                GC.WaitForPendingFinalizers();
            }
            Assert.That(provider.IsAlive, Is.False, "the headers provider's GCHandle was not freed");
        }
    }

    // Kept out of line so no local keeps the provider alive.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailCreatesAndForget(ZerobusSdk sdk, bool headers, bool async, bool inTask)
    {
        var provider = new NoopHeadersProvider();
        var auth = headers ? StreamAuth.Headers(provider) : StreamAuth.OAuth("id", "secret");
        var options = new MultiplexedStreamOptions
        {
            AckCallback = new NoopMuxCallback(),
            Options = StreamConfigurationOptions.Default with { Recovery = false, RecoveryRetries = 0 },
        };
        byte[] badDescriptor = [0xff, 0xff, 0xff];
        for (var i = 0; i < 2; i++)
        {
            if (inTask)
            {
                // A valid JSON create: the task fails to connect to 127.0.0.1:1.
                Assert.That(
                    async () => await sdk.CreateJsonMultiplexedStreamAsync("catalog.schema.table", auth, 2, options),
                    Throws.InstanceOf<ZerobusException>());
            }
            else if (async)
            {
                Assert.That(
                    async () => await sdk.CreateProtoMultiplexedStreamAsync(
                        "catalog.schema.table", badDescriptor, auth, 2, options),
                    Throws.InstanceOf<ZerobusException>());
            }
            else
            {
                Assert.That(
                    () => sdk.CreateProtoMultiplexedStream("catalog.schema.table", badDescriptor, auth, 2, options),
                    Throws.InstanceOf<ZerobusException>());
            }
        }
        return new WeakReference(provider);
    }

    // A create that fails its managed checks (an ordinary ack callback, a bad
    // stream count, a small budget, a null auth) throws before any native
    // call, and leaves no ack entry behind.
    [Test]
    public void RejectedMultiplexedCreate_ThrowsBeforeAnyNativeCall()
    {
        using var sdk = ZerobusSdk.CreateBuilder()
            .Endpoint("http://127.0.0.1:1")
            .UnityCatalogUrl("http://127.0.0.1:1")
            .DisableTls()
            .Build();
        var auth = StreamAuth.OAuth("id", "secret");
        var mux = new MultiplexedStreamOptions { AckCallback = new NoopMuxCallback() };
        var baseline = MultiplexedAckCallbackRegistry.Count;

        var ordinary = mux with
        {
            Options = StreamConfigurationOptions.Default with { AckCallback = new NoopAckCallback() },
        };
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 2, ordinary),
            Throws.ArgumentException.With.Message.Contains("MultiplexedStreamOptions.AckCallback"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 0, mux),
            Throws.InstanceOf<ArgumentOutOfRangeException>().With.Message.Contains("between 1 and 64"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 65, mux),
            Throws.InstanceOf<ArgumentOutOfRangeException>().With.Message.Contains("between 1 and 64"));
        var small = mux with { Options = StreamConfigurationOptions.Default with { MaxInflightRequests = 3 } };
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 4, small),
            Throws.ArgumentException.With.Message.Contains("MaxInflightRequests (3) must be at least streamCount (4)"));
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", null!, 2, mux),
            Throws.ArgumentNullException);
        Assert.That(() => sdk.CreateProtoMultiplexedStream("catalog.schema.table", ReadOnlyMemory<byte>.Empty, auth, 2, mux),
            Throws.ArgumentException);
        Assert.That(() => sdk.CreateJsonMultiplexedStream(null!, auth, 2, mux), Throws.ArgumentNullException);
        foreach (var blank in new[] { "", "  " })
        {
            Assert.That(() => sdk.CreateJsonMultiplexedStream(blank, auth, 2, mux),
                Throws.ArgumentException.With.Property("ParamName").EqualTo("tableName"), $"table name '{blank}'");
        }
        // The async creates fault their returned tasks.
        Assert.That(async () => await sdk.CreateJsonMultiplexedStreamAsync("catalog.schema.table", auth, 2, ordinary),
            Throws.ArgumentException.With.Message.Contains("MultiplexedStreamOptions.AckCallback"));
        var badJsonCreate = sdk.CreateJsonMultiplexedStreamAsync("catalog.schema.table", auth, 0, mux);
        Assert.That(badJsonCreate.IsFaulted, Is.True);
        Assert.That(async () => await badJsonCreate,
            Throws.InstanceOf<ArgumentOutOfRangeException>().With.Message.Contains("between 1 and 64"));
        Assert.That(async () => await sdk.CreateJsonMultiplexedStreamAsync("catalog.schema.table", auth, 4, small),
            Throws.ArgumentException.With.Message.Contains("MaxInflightRequests (3) must be at least streamCount (4)"));
        Assert.That(async () => await sdk.CreateJsonMultiplexedStreamAsync("catalog.schema.table", null!, 2, mux),
            Throws.ArgumentNullException);
        var badProtoCreate = sdk.CreateProtoMultiplexedStreamAsync("catalog.schema.table", ReadOnlyMemory<byte>.Empty, auth, 2, mux);
        Assert.That(badProtoCreate.IsFaulted, Is.True);
        Assert.That(async () => await badProtoCreate, Throws.ArgumentException);
        // streamCount 1 passes the managed checks; the malformed descriptor then
        // fails in the native create.
        Assert.That(() => sdk.CreateProtoMultiplexedStream("catalog.schema.table", new byte[] { 0xff }, auth, 1, mux),
            Throws.InstanceOf<ZerobusException>());

        // The rejected creates registered nothing; the native failure's entry
        // is freed by the FFI's free hook, possibly after the create returned.
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(5);
        while (MultiplexedAckCallbackRegistry.Count != baseline && DateTime.UtcNow < deadline)
            Thread.Sleep(10);
        Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline), "no ack entry is left");

        sdk.Dispose();
        Assert.That(() => sdk.CreateJsonMultiplexedStream("catalog.schema.table", auth, 2, mux),
            Throws.InstanceOf<ObjectDisposedException>());
    }

    [Test]
    public void AsyncCallsAfterDispose_ReturnFaultedTasksUnlessPreCanceled()
    {
        var mux = new JsonZerobusMultiplexedStream(ZerobusMultiplexedStream.Wrap(IntPtr.Zero));
        mux.Dispose();
        var canceled = new CancellationToken(canceled: true);
        Func<CancellationToken, Task>[] calls =
        [
            token => mux.IngestRecordAsync("{}", token),
            token => mux.IngestRecordsAsync(["{}"], token),
            token => mux.WaitForMessageIdAsync(0, token),
            mux.FlushAsync,
            mux.CloseAsync,
            mux.GetUnackedRecordsAsync,
        ];
        foreach (var call in calls)
        {
            var task = call(default);
            Assert.That(task.IsFaulted, Is.True);
            Assert.That(task.Exception!.InnerException, Is.InstanceOf<ObjectDisposedException>());
            Assert.That(call(canceled).IsCanceled, Is.True);
        }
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
