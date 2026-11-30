using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

/// <summary>
/// Multiplexed streams against the mock server: end to end, and concurrent
/// callers sharing one stream.
/// </summary>
/// <remarks>
/// The mock shares one response list per table among all sub-streams; each
/// sub-stream reads the shared index when it opens. So a mux opened with no
/// CreateStream entries and acks [0, 1] acks offsets 0 and 1 on every lane.
/// </remarks>
[TestFixture]
public class MultiplexedStreamIntegrationTests : IntegrationTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(5);

    private class MuxRecorder : IMultiplexedAckCallback
    {
        private readonly ConcurrentDictionary<long, int> _acks = new();
        private readonly ConcurrentQueue<(long Id, string Message)> _errors = new();
        private readonly AckSignal _acked = new();
        private readonly AckSignal _failed = new();

        public IReadOnlyDictionary<long, int> Acks => _acks;
        public (long Id, string Message)[] Errors => _errors.ToArray();

        public virtual void OnAck(long messageId)
        {
            _acks.AddOrUpdate(messageId, 1, (_, n) => n + 1);
            _acked.Signal();
        }

        public void OnError(long messageId, string errorMessage)
        {
            _errors.Enqueue((messageId, errorMessage));
            _failed.Signal();
        }

        public Task WaitForAcksAsync(int count) => _acked.WaitForSignalsAsync(count, Bound);

        public Task WaitForErrorsAsync(int count) => _failed.WaitForSignalsAsync(count, Bound);
    }

    private static List<MockResponse> AckResponses(int records, long delayMs = 0) =>
        Enumerable.Range(0, records).Select(i => MockResponses.RecordAckResponse(i, delayMs)).ToList();

    private static readonly StreamAuth Auth = StreamAuth.Headers(new TestHeadersProvider());

    private static JsonZerobusMultiplexedStream CreateJson(
        ZerobusSdk sdk, int streamCount, IMultiplexedAckCallback? callback = null) =>
        sdk.CreateJsonMultiplexedStream(
            TestTableName, Auth, streamCount, new MultiplexedStreamOptions { AckCallback = callback });

    // A 33-lane JSON mux end to end: negative lane-32 IDs, waits, batches,
    // acks exactly once, recovery and close.
    [Test]
    public async Task MultiplexedStream_EndToEnd()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(2));
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new MuxRecorder();
        var mux = CreateJson(sdk, 33, callback);

        var ids = new List<long>();
        for (var i = 0; i < 33; i++)
            ids.Add(mux.IngestRecord($"{{\"id\": {i}}}"));
        Assert.That(ids[32], Is.LessThan(0), "the lane-32 message ID is negative");
        mux.WaitForMessageId(ids[32]);
        var batch = mux.IngestRecords(["{\"id\": 33}", "{\"id\": 34}"]);
        Assert.That(batch, Is.Not.Null);
        ids.Add(batch!.Value);
        Assert.That(mux.IngestRecords([]), Is.Null, "an empty batch on an open mux");
        mux.Flush();

        await callback.WaitForAcksAsync(ids.Count);
        Assert.That(callback.Acks.Keys, Is.EquivalentTo(ids));
        Assert.That(callback.Acks.Values, Is.All.EqualTo(1), "each ID is acked exactly once");
        Assert.That(callback.Errors, Is.Empty);

        Assert.That(mux.IsClosed(), Is.False);
        // Close first: GetUnackedRecords closes natively on its own, so it
        // would hide a Close that does nothing.
        mux.Close();
        Assert.That(mux.IsClosed(), Is.True);
        Assert.That(mux.GetUnackedRecords(), Is.Empty);
        Assert.DoesNotThrow(mux.Close, "a second Close returns without error");
        // Core text: checked by class and retryability only.
        foreach (var call in new Action[] { () => mux.IngestRecord("{}"), () => mux.IngestRecords([]) })
            Assert.That(call, Throws.InstanceOf<ZerobusException>().With.Property("IsRetryable").False);

        mux.Dispose();
        Assert.That(() => mux.IngestRecord("{}"), Throws.InstanceOf<ObjectDisposedException>());
        Assert.That(mux.IsClosed(), Is.True, "IsClosed is true after Dispose and does not throw");
        // The FFI's free hook drops the registry entry, so nothing keeps the
        // callback alive once the test lets go of it.
        var callbackRef = new WeakReference(callback);
        callback = null!;
        mux = null!;
        await AssertCollectedAsync(callbackRef, "the mux ack callback after Dispose");
    }

    // A protobuf mux: single records (array and span) and a batch.
    [Test]
    public async Task ProtoMultiplexedStream_IngestsAndFlushes()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(3));
        using var sdk = CreateDefaultSdk(fixture);
        using var mux = sdk.CreateProtoMultiplexedStream(
            TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1);

        byte[] record = [0x08, 0x01];
        var first = mux.IngestRecord(record);
        var second = mux.IngestRecord(record.AsSpan());
        var batch = mux.IngestRecords([record, record]);
        Assert.That(new[] { first, second, batch!.Value }, Is.Unique);
        mux.Flush();
        mux.Close();
        Assert.That(mux.GetUnackedRecords(), Is.Empty);
    }

    // The descriptor is a ReadOnlyMemory slice. The padding bytes (field 0,
    // wire type 7) fail any protobuf parse, so only the exact slice creates:
    // the create proves that both the offset and the length are used.
    [Test]
    public async Task ProtoMultiplexedStream_ReadOnlyMemorySliceUsesOffsetAndLength()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(1));
        using var sdk = CreateDefaultSdk(fixture);
        byte[] padded = [0x07, .. TestDescriptor.CreateTestDescriptorProto(), 0x07];

        Assert.That(() => sdk.CreateProtoMultiplexedStream(TestTableName, padded, Auth, 1),
            Throws.InstanceOf<ZerobusException>(), "the padded bytes do not parse");

        using var mux = sdk.CreateProtoMultiplexedStream(
            TestTableName, padded.AsMemory(1, padded.Length - 2), Auth, 1);
        mux.IngestRecord([0x08, 0x01]);
        mux.Flush();
        mux.Close();
        Assert.That(mux.GetUnackedRecords(), Is.Empty);
    }

    // With no acks, recovery returns the exact proto payloads: a sliced span,
    // records of different lengths, and an empty record.
    [Test]
    public async Task ProtoMultiplexedStream_RecoversExactPayloads()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateProtoMultiplexedStream(
            TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1, new MultiplexedStreamOptions
            {
                Options = CreateDefaultOptions() with { FlushTimeoutMs = 300 },
            });

        byte[] buffer = [0xAA, 0x08, 0x01, 0x10, 0x02, 0xBB];
        mux.IngestRecord(buffer.AsSpan(1, 4));
        mux.IngestRecord([0x08, 0x07]);
        mux.IngestRecord([]);
        mux.IngestRecords([[0x08, 0x01, 0x10, 0x02, 0x18, 0x03], []]);

        var unacked = mux.GetUnackedRecords().Select(r => r.ToArray()).ToArray();
        Assert.That(unacked, Is.EqualTo(new byte[][]
        {
            [0x08, 0x01, 0x10, 0x02],
            [0x08, 0x07],
            [],
            [0x08, 0x01, 0x10, 0x02, 0x18, 0x03],
            [],
        }));
        // The records were never acked, so Dispose logs the close timeout.
        Assert.DoesNotThrow(mux.Dispose);
    }

    // No acks and FlushTimeoutMs 300: the close flush times out, so Close throws
    // and Dispose logs the error with Trace.TraceError.
    [TestCase(false)]
    [TestCase(true)]
    [NonParallelizable]
    public async Task CloseError_DisposeLogsAndCloseThrows(bool dispose)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeoutMs = 300 },
        });
        mux.IngestRecord("{}");

        using var output = new StringWriter();
        using var log = new TextWriterTraceListener(output);
        Trace.Listeners.Add(log);
        try
        {
            if (dispose)
            {
                Assert.DoesNotThrow(mux.Dispose);
                log.Flush();
                Assert.That(output.ToString(), Does.Contain("close during Dispose failed").And.Contain(nameof(ZerobusException)));
            }
            else
            {
                Assert.That(mux.Close, Throws.InstanceOf<ZerobusException>());
            }
        }
        finally
        {
            Trace.Listeners.Remove(log);
            mux.Dispose();
        }
    }

    // A throwing TraceListener must not skip the native free: the free runs in
    // a finally after the log, so Dispose throws the listener's exception (not
    // a ZerobusException) and the stream still releases its resources, here the
    // headers provider only the stream references.
    [Test]
    [NonParallelizable]
    public async Task ThrowingTraceListener_DisposeStillFreesNativeStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var (mux, provider) = CreateWithFreshProvider(sdk, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeoutMs = 300 },
        });
        mux.IngestRecord("{}");

        var listener = new ThrowingTraceListener();
        Trace.Listeners.Add(listener);
        try
        {
            Assert.That(mux.Dispose, Throws.InstanceOf<SentinelTraceException>());
            mux = null!;
            await AssertCollectedAsync(provider, "the headers provider after a throwing-trace Dispose");
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            mux?.Dispose();
        }
    }

    // Concurrent sync ingests share one mux and get distinct IDs; a call after
    // Dispose throws ObjectDisposedException.
    [Test]
    [NonParallelizable]
    public async Task ConcurrentIngests_GetDistinctIds()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(8));
        using var sdk = CreateDefaultSdk(fixture);
        var mux = CreateJson(sdk, 1);

        var ids = new ConcurrentBag<long>();
        var threads = Enumerable.Range(0, 8).Select(_ => new Thread(() => ids.Add(mux.IngestRecord("{}")))).ToList();
        threads.ForEach(t => t.Start());
        threads.ForEach(t => Assert.That(t.Join(Bound), Is.True, "an ingest thread did not finish"));
        Assert.That(ids.Distinct().Count(), Is.EqualTo(8), "8 concurrent ingests get distinct IDs");

        mux.Flush();
        mux.Dispose();
        Assert.That(() => mux.IngestRecord("{}"), Throws.InstanceOf<ObjectDisposedException>());
    }

    // Dispose waits for a blocking call still in progress: with one in-flight
    // slot and r0's ack delayed, r1's IngestRecord waits for capacity, and
    // Dispose returns only after that ingest returned. A call racing Dispose
    // gets ObjectDisposedException; Dispose logs a close error.
    [Test]
    [NonParallelizable]
    public async Task Dispose_WaitsForCallInProgress()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("lane-0"),
            MockResponses.RecordAckResponse(0, 1000),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "unused"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { MaxInflightRequests = 1 },
        });
        mux.IngestRecord("{\"id\": 0}");

        var order = 0;
        var ingestReturned = 0;
        var ingest = new Thread(() =>
        {
            mux.IngestRecord("{\"id\": 1}");
            ingestReturned = Interlocked.Increment(ref order);
        });
        ingest.Start();
        // No hook shows when the ingest is waiting for capacity; give it time to.
        await Task.Delay(500);
        var disposeReturned = 0;
        var dispose = Task.Run(() =>
        {
            try { mux.Dispose(); }
            finally { disposeReturned = Interlocked.Increment(ref order); }
        });
        var deadline = DateTime.UtcNow + Bound;
        while (!mux.IsClosed() && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        Assert.That(() => mux.IngestRecord("{}"), Throws.InstanceOf<ObjectDisposedException>(), "a call racing Dispose");
        await dispose.WaitAsync(Bound);

        Assert.That(ingest.Join(Bound), Is.True, "the ingest did not finish");
        Assert.That(ingestReturned, Is.EqualTo(1), "the ingest returned before Dispose did");
        Assert.That(disposeReturned, Is.EqualTo(2));
    }

    // A lane failure: OnError gets each pending ID with the mock's error, Flush
    // fails, the mux is closed, and the records are recoverable exactly as
    // sent (incl. multibyte UTF-8).
    [Test]
    public async Task Mux_LaneFailureKeepsUnackedRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // The mock ends the stream with Internal "mock response indicated stop"
        // whatever status this entry names; the delay lets the batch go out too.
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("lane-0"),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "unused", 200),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new MuxRecorder();
        // Recovery off (CreateDefaultOptions), so the failure is terminal.
        var (mux, provider) = CreateWithFreshProvider(sdk, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeoutMs = 5000 },
            AckCallback = callback,
        });

        string[] records = ["{\"id\": 0}", "{\"név\": \"Łódź 😀\"}", "{\"日本\": \"語\"}"];
        var id = mux.IngestRecord(records[0]);
        var batchId = mux.IngestRecords(records[1..])!.Value;
        Assert.That(mux.Flush, Throws.InstanceOf<ZerobusException>()
            .With.Message.Contains("mock response indicated stop"));
        await callback.WaitForErrorsAsync(2);
        Assert.That(callback.Errors.Select(e => e.Id), Is.EquivalentTo(new[] { id, batchId }));
        Assert.That(callback.Errors.Select(e => e.Message), Has.All.Contains("mock response indicated stop"));
        Assert.That(mux.IsClosed(), Is.True);
        Assert.That(mux.GetUnackedRecords(), Is.EqualTo(records));
        // Dispose logs the close failure and releases the provider.
        Assert.DoesNotThrow(mux.Dispose);
        mux = null!;
        await AssertCollectedAsync(provider, "the headers provider after a failing Dispose");
    }

    // StreamAuth.Headers: the provider is called when the lanes open, and it
    // is released after Dispose.
    [Test]
    public async Task MuxOpen_WithHeadersProvider()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var (mux, provider, calls) = OpenCounting(sdk, 2);
        // A lower bound: the provider reaches both lanes; a lane open may
        // fetch headers more than once (core behavior).
        Assert.That(calls, Is.GreaterThanOrEqualTo(2), "the provider is called for each lane at open");
        mux.Close();
        mux.Dispose();
        mux = null!;
        await AssertCollectedAsync(provider, "the headers provider after Dispose");
    }

    // Opens a mux whose CountingHeadersProvider is referenced only by the
    // stream (Debug builds keep locals alive to the end of the method).
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (JsonZerobusMultiplexedStream Mux, WeakReference Provider, int Calls) OpenCounting(
        ZerobusSdk sdk, int streamCount)
    {
        var provider = new CountingHeadersProvider();
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, StreamAuth.Headers(provider), streamCount);
        return (mux, new WeakReference(provider), provider.Calls);
    }

    // The same with a plain provider and options.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (JsonZerobusMultiplexedStream Mux, WeakReference Provider) CreateWithFreshProvider(
        ZerobusSdk sdk, int streamCount, MultiplexedStreamOptions options)
    {
        var provider = new TestHeadersProvider();
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, StreamAuth.Headers(provider), streamCount, options);
        return (mux, new WeakReference(provider));
    }

    // Bounded: a few collections let the provider's handle be freed.
    private static async Task AssertCollectedAsync(WeakReference reference, string what)
    {
        for (var i = 0; i < 20 && reference.IsAlive; i++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            await Task.Delay(50);
        }
        Assert.That(reference.IsAlive, Is.False, $"{what} was not released");
    }

    // A listener whose output throws, to prove a logging failure does not
    // change what Dispose does with the native handle.
    private sealed class ThrowingTraceListener : TraceListener
    {
        public override void Write(string? message) => throw new SentinelTraceException();

        public override void WriteLine(string? message) => throw new SentinelTraceException();
    }

    // Marks the failure as the listener's, not the SDK's.
    private sealed class SentinelTraceException : Exception
    {
    }

    // Close waits for callbacks still pending when it starts, as on an
    // ordinary stream.
    [Test]
    public async Task Mux_CallbacksGatedLikeOrdinary()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // One ack covers all 3 records, so the other 2 callbacks queue behind
        // the first, and Close's flush never waits behind it.
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(2)]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new GatedMuxRecorder();
        using var mux = CreateJson(sdk, 1, callback);

        var ids = Enumerable.Range(0, 3).Select(i => mux.IngestRecord($"{{\"id\": {i}}}")).ToList();
        Assert.That(await callback.Entered.WaitAsync(Bound), Is.True, "the first OnAck did not start");
        var close = Task.Run(mux.Close);
        // Give Close time to return early, if it would.
        await Task.Delay(300);
        Assert.That(close.IsCompleted, Is.False, "Close returned while a callback was blocked");
        callback.Release.Release();
        await close.WaitAsync(Bound);
        Assert.That(callback.Acks.Keys, Is.EquivalentTo(ids), "every callback ran before Close returned");
    }

    // A blocking call made from an ack callback fails at once with a fixed,
    // non-retryable error; the stream stays open and still closes.
    [Test]
    public async Task AckCallback_BlockingMuxCallFailsAtOnce()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new ReentrantMuxRecorder();
        using var mux = CreateJson(sdk, 1, callback);
        callback.Mux = mux;

        mux.IngestRecord("{\"id\": 0}");
        Assert.That(await callback.Done.WaitAsync(Bound), Is.True, "the callback did not finish its calls");
        Assert.That(callback.Calls.Select(c => c.Call),
            Is.EqualTo(new[] { "Flush", "WaitForMessageId", "IngestRecord", "Close", "GetUnackedRecords", "Dispose" }));
        foreach (var (call, error, elapsed) in callback.Calls)
        {
            Assert.That(elapsed, Is.LessThan(TimeSpan.FromSeconds(1)), $"{call} did not fail at once");
            Assert.That(error, Is.InstanceOf<ZerobusException>(), call);
            var zerobus = (ZerobusException)error!;
            Assert.That(zerobus.IsRetryable, Is.False, call);
            // Message carries the class prefix, then the fixed text.
            Assert.That(zerobus.Message, Does.Contain(ZerobusMultiplexedStream.BlockingCallInAckCallback), call);
        }
        Assert.That(mux.IsClosed(), Is.False, "the rejected calls leave the stream open");
        mux.Close();
    }

    // A repeated Dispose waits for the first one, so a concurrent second
    // Dispose returns only after it; from an ack callback, a second Dispose
    // returns at once without throwing (the first Dispose waits for it). The
    // first Dispose's close drains the callback, so a second Dispose that
    // waited for it returns only after the callback finished.
    [Test]
    [NonParallelizable]
    public async Task SecondDispose_WaitsForFirstExceptInCallback()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, [MockResponses.RecordAckResponse(0)]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new DisposingMuxRecorder();
        var mux = CreateJson(sdk, 1, callback);
        callback.Mux = mux;

        mux.IngestRecord("{\"id\": 0}");
        Assert.That(await callback.Entered.WaitAsync(Bound), Is.True, "the first OnAck did not start");
        var first = Task.Run(mux.Dispose);
        // IsClosed is true once the first Dispose began.
        var deadline = DateTime.UtcNow + Bound;
        while (!mux.IsClosed() && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        // Whether the callback had finished when this Dispose returned.
        var second = Task.Run(() => { mux.Dispose(); return callback.Finished; });
        // Give the second Dispose time to return early, if it would.
        await Task.Delay(300);
        Assert.That(second.IsCompleted, Is.False, "a second Dispose returned before the first");
        Assert.That(first.IsCompleted, Is.False, "the first Dispose did not wait for the callback");

        callback.Go.Release();
        Assert.That(await callback.Done.WaitAsync(Bound), Is.True, "the callback did not finish");
        Assert.That(callback.Error, Is.Null, "a second Dispose from a callback does not throw");
        Assert.That(callback.Elapsed, Is.LessThan(TimeSpan.FromSeconds(1)), "it returns at once");
        await first.WaitAsync(Bound);
        Assert.That(await second.WaitAsync(Bound), Is.True,
            "the second Dispose returned before the first one's close finished");
    }

    // Counts GetHeaders calls.
    private sealed class CountingHeadersProvider : IHeadersProvider
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public IDictionary<string, string> GetHeaders()
        {
            Interlocked.Increment(ref _calls);
            return new TestHeadersProvider().GetHeaders();
        }
    }

    // A MuxRecorder whose first OnAck signals Entered and blocks until Release.
    private sealed class GatedMuxRecorder : MuxRecorder
    {
        private int _calls;

        public SemaphoreSlim Entered { get; } = new(0);
        public SemaphoreSlim Release { get; } = new(0);

        public override void OnAck(long messageId)
        {
            if (Interlocked.Increment(ref _calls) == 1)
            {
                Entered.Release();
                Release.Wait(TimeSpan.FromSeconds(10));
            }
            base.OnAck(messageId);
        }
    }

    // A MuxRecorder whose first OnAck signals Entered, waits for Go, then
    // calls Dispose on its own stream and records the outcome.
    private class DisposingMuxRecorder : MuxRecorder
    {
        private int _calls;

        public JsonZerobusMultiplexedStream? Mux { get; set; }
        public SemaphoreSlim Entered { get; } = new(0);
        public SemaphoreSlim Go { get; } = new(0);
        public SemaphoreSlim Done { get; } = new(0);
        public Exception? Error { get; private set; }
        public TimeSpan Elapsed { get; private set; }
        public bool Finished => Volatile.Read(ref _finished) != 0;

        private int _finished;

        public override void OnAck(long messageId)
        {
            var first = Interlocked.Increment(ref _calls) == 1;
            if (first && Mux is { } mux)
            {
                Entered.Release();
                Go.Wait(TimeSpan.FromSeconds(10));
                var started = Stopwatch.StartNew();
                try
                {
                    mux.Dispose();
                }
                catch (Exception e)
                {
                    Error = e;
                }
                Elapsed = started.Elapsed;
                Done.Release();
            }
            base.OnAck(messageId);
            if (first)
                Volatile.Write(ref _finished, 1);
        }
    }

    // A MuxRecorder whose first OnAck calls blocking methods of its own
    // stream and records what each one threw and how long it took.
    private class ReentrantMuxRecorder : MuxRecorder
    {
        private int _calls;

        public JsonZerobusMultiplexedStream? Mux { get; set; }
        public SemaphoreSlim Done { get; } = new(0);
        public List<(string Call, Exception? Error, TimeSpan Elapsed)> Calls { get; } = [];

        public override void OnAck(long messageId)
        {
            if (Interlocked.Increment(ref _calls) == 1 && Mux is { } mux)
            {
                Record("Flush", mux.Flush);
                Record("WaitForMessageId", () => mux.WaitForMessageId(messageId));
                Record("IngestRecord", () => mux.IngestRecord("{}"));
                // Close and GetUnackedRecords wait behind the FFI's write lock;
                // from a callback they must fail fast instead of waiting for it.
                Record("Close", mux.Close);
                Record("GetUnackedRecords", () => mux.GetUnackedRecords());
                Record("Dispose", mux.Dispose);
                Done.Release();
            }
            base.OnAck(messageId);
        }

        private void Record(string call, Action action)
        {
            var started = Stopwatch.StartNew();
            Exception? error = null;
            try
            {
                action();
            }
            catch (Exception e)
            {
                error = e;
            }
            Calls.Add((call, error, started.Elapsed));
        }
    }
}
