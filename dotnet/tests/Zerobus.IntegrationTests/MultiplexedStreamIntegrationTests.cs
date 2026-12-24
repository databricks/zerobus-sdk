using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

/// <summary>
/// Multiplexed streams against the mock server: end to end, the sync/async
/// pairs, and Dispose against pending and concurrent calls.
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

    [TestCase("pat", false)]
    [TestCase("pat", true)]
    [TestCase("federated", false)]
    [TestCase("federated", true)]
    public async Task MultiplexedStreamUsesSharedAuthentication(string kind, bool asyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(2));
        await using var endpoint = await TokenEndpointFixture.StartAsync(200,
            """{"access_token":"exchanged","token_type":"Bearer","expires_in":3600}""");
        using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl)
            .UnityCatalogUrl(endpoint.WorkspaceUrl).DisableTls().Build();
        var auth = kind == "pat"
            ? StreamAuth.PersonalAccessToken("test-token")
            : StreamAuth.FederatedAsync(_ => Task.FromResult("external"), "workload-id");
        var options = new MultiplexedStreamOptions { Options = CreateDefaultOptions() };
        if (kind == "pat" && (NativeMethods.FfiFeatures() & 1UL) == 0)
        {
            var error = asyncCreate
                ? Assert.ThrowsAsync<ZerobusException>(async () => await sdk.CreateJsonMultiplexedStreamAsync(TestTableName, auth, 2, options))
                : Assert.Throws<ZerobusException>(() => sdk.CreateJsonMultiplexedStream(TestTableName, auth, 2, options));
            Assert.That(error!.IsRetryable, Is.False);
            Assert.That(error.RawMessage, Does.Contain("without the 'pat-auth' feature"));
            return;
        }
        await using var mux = asyncCreate
            ? await sdk.CreateJsonMultiplexedStreamAsync(TestTableName, auth, 2, options)
            : sdk.CreateJsonMultiplexedStream(TestTableName, auth, 2, options);
        for (int i = 0; i < 4; i++)
            mux.IngestRecord("{}");
        await mux.FlushAsync();
        var authorization = fixture.MockServer.GetLastRequestHeaders(TestTableName)["authorization"];
        Assert.That(authorization, Is.EqualTo(kind == "pat" ? "Bearer test-token" : "Bearer exchanged"));
        Assert.That(await mux.IsClosedAsync(), Is.False);
        await mux.CloseAsync();
        Assert.That(await mux.IsClosedAsync(), Is.True);
    }

    [Test]
    public async Task NulInputIsRejectedBeforeIngest()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(2));
        using var sdk = CreateDefaultSdk(fixture);
        Assert.Throws<ArgumentException>(() => sdk.CreateJsonMultiplexedStream(TestTableName + "\0", Auth, 1));
        await using var mux = CreateJson(sdk, 1);
        const string invalid = "{}\0{}";
        Assert.Throws<ArgumentException>(() => mux.IngestRecord(invalid));
        Assert.Throws<ArgumentException>(() => mux.IngestRecords(["{}", invalid]));
        Assert.ThrowsAsync<ArgumentException>(async () => await mux.IngestRecordAsync(invalid));
        Assert.ThrowsAsync<ArgumentException>(async () => await mux.IngestRecordsAsync(["{}", invalid]));
        for (int i = 0; i < 2; i++) mux.IngestRecord("{}");
        await mux.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }

    [Test]
    public async Task CancellationAfterSubmissionStillReportsIngestOutcome()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(2));
        using var sdk = CreateDefaultSdk(fixture);
        await using var mux = sdk.CreateProtoMultiplexedStream(
            TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1);
        using var cts = new CancellationTokenSource();
        var record = new byte[] { 0xff, 0x08, 0x01, 0xff }.AsMemory(1, 2);
        var first = mux.IngestRecordAsync(record, cts.Token);
        var second = mux.IngestRecordsAsync([[0x08, 0x02]], cts.Token);
        cts.Cancel();
        await mux.FlushAsync();
        Assert.That(await second, Is.Not.Null);
        Assert.That(await first, Is.Not.EqualTo(await second));
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        Assert.That(mux.IsClosedAsync(cts.Token).IsCanceled, Is.True);
    }

    // A 33-lane JSON mux end to end: negative lane-32 IDs, waits, batches,
    // acks exactly once, recovery and close.
    [Test]
    public async Task MultiplexedStream_EndToEnd()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(2));
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new MuxRecorder();
        // Opened through the async create, so one async create succeeds.
        var mux = await sdk.CreateJsonMultiplexedStreamAsync(
            TestTableName, Auth, 33, new MultiplexedStreamOptions { AckCallback = callback });

        var ids = new List<long>();
        for (var i = 0; i < 33; i++)
            ids.Add(mux.IngestRecord($"{{\"id\": {i}}}"));
        Assert.That(ids[32], Is.LessThan(0), "the lane-32 message ID is negative");
        mux.WaitForMessageId(ids[32]);
        var batch = mux.IngestRecords(["{\"id\": 33}", "{\"id\": 34}"]);
        Assert.That(batch, Is.Not.Null);
        ids.Add(batch!.Value);
        Assert.That(mux.IngestRecords([]), Is.Null, "an empty batch on an open mux");
        // An async batch with a NULL element fails, and the stream stays usable.
        Assert.That(async () => await mux.IngestRecordsAsync(["{}", null!]), Throws.InstanceOf<ArgumentNullException>());
        await mux.FlushAsync().WaitAsync(Bound);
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
                Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(300) },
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

    // No acks and a 300 ms flush timeout: the close flush times out, so Close and
    // CloseAsync throw, and Dispose and DisposeAsync log the error with
    // Trace.TraceError.
    [TestCase("Close")]
    [TestCase("Dispose")]
    [TestCase("CloseAsync")]
    [TestCase("DisposeAsync")]
    [NonParallelizable]
    public async Task CloseError_DisposeLogsAndCloseThrows(string operation)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(300) },
        });
        mux.IngestRecord("{}");

        using var output = new StringWriter();
        using var log = new TextWriterTraceListener(output);
        Trace.Listeners.Add(log);
        try
        {
            if (operation == "Dispose")
                Assert.DoesNotThrow(mux.Dispose);
            else if (operation == "DisposeAsync")
                await mux.DisposeAsync().AsTask().WaitAsync(Bound);
            else if (operation == "Close")
                Assert.That(mux.Close, Throws.InstanceOf<ZerobusException>());
            else
                Assert.That(async () => await mux.CloseAsync().WaitAsync(Bound), Throws.InstanceOf<ZerobusException>());

            if (operation.StartsWith("Dispose", StringComparison.Ordinal))
            {
                log.Flush();
                const string logged = "close failed during disposal";
                Assert.That(output.ToString(), Does.Contain(logged).And.Contain(nameof(ZerobusException)));
            }
        }
        finally
        {
            Trace.Listeners.Remove(log);
            mux.Dispose();
        }
    }

    // A throwing trace listener must not skip cleanup or escape disposal.
    [Test]
    [NonParallelizable]
    public async Task ThrowingTraceListener_DisposeStillFreesNativeStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var (mux, provider) = CreateWithFreshProvider(sdk, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(300) },
        });
        mux.IngestRecord("{}");

        var listener = new ThrowingTraceListener();
        Trace.Listeners.Add(listener);
        try
        {
            Assert.That(mux.Dispose, Throws.Nothing);
            mux = null!;
            await AssertCollectedAsync(provider, "the headers provider after a throwing-trace Dispose");
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            mux?.Dispose();
        }
    }

    // Same for DisposeAsync: a throwing TraceListener must not skip the native
    // free. The free hook drops the mux ack callback from the registry, so the
    // registry count back at its baseline proves the free ran.
    [Test]
    [NonParallelizable]
    public async Task ThrowingTraceListener_DisposeAsyncStillFreesNativeStream()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var baseline = MultiplexedAckCallbackRegistry.Count;
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            AckCallback = new MuxRecorder(),
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(300) },
        });
        mux.IngestRecord("{}");
        Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline + 1),
            "precondition: the mux holds the callback");

        var listener = new ThrowingTraceListener();
        Trace.Listeners.Add(listener);
        try
        {
            Assert.That(async () => await mux.DisposeAsync().AsTask().WaitAsync(Bound),
                Throws.Nothing);
            var deadline = DateTime.UtcNow + Bound;
            while (MultiplexedAckCallbackRegistry.Count > baseline && DateTime.UtcNow < deadline)
                await Task.Delay(50);
            Assert.That(MultiplexedAckCallbackRegistry.Count, Is.EqualTo(baseline),
                "the free did not drop the ack callback");
        }
        finally
        {
            Trace.Listeners.Remove(listener);
            await mux.DisposeAsync();
        }
    }

    [Test]
    public async Task AsyncIngest_InvalidArgumentsThrowBeforeSubmission()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        using var json = CreateJson(sdk, 1);
        using var proto = sdk.CreateProtoMultiplexedStream(
            TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1);

        foreach (var token in new[] { CancellationToken.None, new CancellationToken(canceled: true) })
        {
            Assert.Throws<ArgumentNullException>(() => _ = json.IngestRecordAsync(null!, token));
            Assert.Throws<ArgumentNullException>(() => _ = json.IngestRecordsAsync(null!, token));
            Assert.Throws<ArgumentNullException>(() => _ = proto.IngestRecordAsync(null!, token));
            Assert.Throws<ArgumentNullException>(() => _ = proto.IngestRecordsAsync(null!, token));
            Assert.Throws<ArgumentException>(() => _ = json.IngestRecordAsync("{}\0suffix", token));
            Assert.Throws<ArgumentException>(() => _ = json.IngestRecordsAsync(["{}", "{}\0suffix"], token));
            Assert.Throws<ArgumentNullException>(() => _ = proto.IngestRecordsAsync([null!], token));
        }
        Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero);
    }

    // A pre-canceled token cancels the task before any native call; the mux
    // still ingests and flushes after it.
    [TestCase(false)]
    [TestCase(true)]
    public async Task PreCanceledIngest_SendsNoRecordAndStreamRemainsUsable(bool proto)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(1));
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        if (proto)
        {
            using var mux = sdk.CreateProtoMultiplexedStream(
                TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1);
            var canceled = mux.IngestRecordAsync([0x08, 0x01], cts.Token);
            Assert.That(async () => await canceled, Throws.InstanceOf<OperationCanceledException>());
            Assert.That(canceled.IsCanceled, Is.True);
            await mux.IngestRecordAsync([0x08, 0x01]).WaitAsync(Bound);
            await mux.FlushAsync().WaitAsync(Bound);
        }
        else
        {
            using var mux = CreateJson(sdk, 1);
            var canceled = mux.IngestRecordAsync("{}", cts.Token);
            Assert.That(async () => await canceled, Throws.InstanceOf<OperationCanceledException>());
            Assert.That(canceled.IsCanceled, Is.True);
            await mux.IngestRecordAsync("{}").WaitAsync(Bound);
            await mux.FlushAsync().WaitAsync(Bound);
        }
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));
    }

    // A pre-canceled token on each call that has its own cancellation check:
    // the task is canceled before any native call. No record is written, the
    // stream stays open, and no create reaches the server.
    [TestCase("IngestRecordsAsync")]
    [TestCase("CloseAsync")]
    [TestCase("GetUnackedRecordsAsync")]
    [TestCase("CreateAsync")]
    public async Task PreCanceledCall_NoNativeEffect(string call)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(1));
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        if (call == "CreateAsync")
        {
            Assert.That(async () => await sdk.CreateJsonMultiplexedStreamAsync(TestTableName, Auth, 1, null, cts.Token),
                Throws.InstanceOf<OperationCanceledException>());
            // A bounded settle: a native create would have reached the server by now.
            await Task.Delay(200);
            Assert.That(fixture.MockServer.GetLastRequestHeaders(TestTableName), Is.Empty, "no create reached the server");
            return;
        }

        using var mux = CreateJson(sdk, 1);
        Func<Task> pending = call switch
        {
            "IngestRecordsAsync" => () => mux.IngestRecordsAsync(["{}"], cts.Token),
            "CloseAsync" => () => mux.CloseAsync(cts.Token),
            _ => () => mux.GetUnackedRecordsAsync(cts.Token),
        };
        Assert.That(async () => await pending(), Throws.InstanceOf<OperationCanceledException>());
        // A bounded settle: a native call would have shown up by now.
        await Task.Delay(200);
        if (call == "IngestRecordsAsync")
            Assert.That(fixture.MockServer.GetWriteCount(), Is.Zero, "no record was written");
        else
            Assert.That(mux.IsClosed(), Is.False, "the stream stays open");
    }

    // A canceled FlushAsync stops waiting well before the flush timeout, and the
    // stream still disposes afterwards.
    [Test]
    public async Task CanceledFlush_StopsWaitAndStreamStillDisposes()
    {
        const int flushTimeoutMs = 1200;
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(flushTimeoutMs) },
        });
        mux.IngestRecord("{}");
        var deadline = DateTime.UtcNow + Bound;
        while (fixture.MockServer.GetWriteCount() == 0 && DateTime.UtcNow < deadline)
            await Task.Yield();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(1));

        using var cts = new CancellationTokenSource();
        var flush = mux.FlushAsync(cts.Token);
        Assert.That(flush.IsCompleted, Is.False);
        var clock = Stopwatch.StartNew();
        cts.Cancel();
        Assert.That(async () => await flush.WaitAsync(Bound), Throws.InstanceOf<OperationCanceledException>());
        Assert.That(clock.Elapsed, Is.LessThan(TimeSpan.FromMilliseconds(flushTimeoutMs / 2)),
            "the canceled flush waited for the native timeout");
        Assert.That(flush.IsCanceled, Is.True);
        await mux.DisposeAsync().AsTask().WaitAsync(Bound);
        Assert.That(mux.IsClosed(), Is.True);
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
    [TestCase(false)]
    [TestCase(true)]
    public async Task Mux_LaneFailureKeepsUnackedRecords(bool useAsync)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // Delay the permission error until the batch is in flight.
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("lane-0"),
            MockResponses.ErrorResponse(StatusCode.PermissionDenied, "write denied", 200),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new MuxRecorder();
        // Recovery off (CreateDefaultOptions), so the failure is terminal.
        var (mux, provider) = CreateWithFreshProvider(sdk, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(5000) },
            AckCallback = callback,
        });

        string[] records = ["{\"id\": 0}", "{\"név\": \"Łódź 😀\"}", "{\"日本\": \"語\"}"];
        var id = mux.IngestRecord(records[0]);
        var batchId = mux.IngestRecords(records[1..])!.Value;
        var failure = Assert.Throws<ZerobusException>(mux.Flush)!;
        Assert.That(failure.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(failure.GrpcCode, Is.EqualTo((int)StatusCode.PermissionDenied));
        Assert.That(failure.IsRetryable, Is.False);
        await callback.WaitForErrorsAsync(2);
        Assert.That(callback.Errors.Select(e => e.Id), Is.EquivalentTo(new[] { id, batchId }));
        Assert.That(callback.Errors.Select(e => e.Message), Has.All.Contains("write denied"));
        Assert.That(mux.IsClosed(), Is.True);
        var unacked = useAsync ? await mux.GetUnackedRecordsAsync() : mux.GetUnackedRecords();
        Assert.That(unacked, Is.EqualTo(records));
        // The provider is released after disposal.
        if (useAsync)
            await mux.DisposeAsync();
        else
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
            Is.EqualTo(new[]
            {
                "Flush", "WaitForMessageId", "IngestRecord", "Close", "GetUnackedRecords", "Dispose", "DisposeAsync",
            }));
        foreach (var (call, error, elapsed) in callback.Calls)
        {
            Assert.That(elapsed, Is.LessThan(TimeSpan.FromSeconds(1)), $"{call} did not fail at once");
            Assert.That(error, Is.InstanceOf<ZerobusException>(), call);
            var zerobus = (ZerobusException)error!;
            Assert.That(zerobus.IsRetryable, Is.False, call);
            Assert.That(zerobus.ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback), call);
            // Message carries the class prefix, then the fixed text.
            Assert.That(zerobus.Message, Does.Contain(ZerobusMultiplexedStream.BlockingCallInAckCallback), call);
        }
        Assert.That(mux.IsClosed(), Is.False, "the rejected calls leave the stream open");
        // The async call from the same callback was accepted and completes.
        await callback.FlushAsyncFromCallback!.WaitAsync(Bound);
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
        Assert.That(callback.Error, Is.Null, "a second Dispose or DisposeAsync from a callback does not throw");
        Assert.That(callback.DisposeAsyncCompleted, Is.True, "a second DisposeAsync from a callback completes at once");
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
        public bool DisposeAsyncCompleted { get; private set; }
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
                    DisposeAsyncCompleted = mux.DisposeAsync().IsCompleted;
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

        // An async call from the same callback, not awaited there.
        public Task? FlushAsyncFromCallback { get; private set; }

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
                // Throws at the call, not in the returned task.
                Record("DisposeAsync", () => _ = mux.DisposeAsync());
                FlushAsyncFromCallback = mux.FlushAsync();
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

    private sealed record Pair(string Name, Func<object?> Sync, Func<Task<object?>> Async);

    private static async Task<(object? Value, Exception? Error)> Outcome(Func<Task<object?>> call)
    {
        try
        {
            return (await call(), null);
        }
        catch (Exception ex)
        {
            return (null, ex);
        }
    }

    // The sync and async forms of one operation on a 1-lane mux.
    private static Pair JsonPair(string op, JsonZerobusMultiplexedStream mux, long ackedId) => op switch
    {
        "IngestRecord" => new(op, () => mux.IngestRecord("{}"), async () => await mux.IngestRecordAsync("{}")),
        "IngestRecords" => new(op, () => mux.IngestRecords(["{}", "{}"]),
            async () => await mux.IngestRecordsAsync(["{}", "{}"])),
        "WaitForMessageId" => new(op, () => { mux.WaitForMessageId(ackedId); return null; },
            async () => { await mux.WaitForMessageIdAsync(ackedId); return null; }),
        "Flush" => new(op, () => { mux.Flush(); return null; }, async () => { await mux.FlushAsync(); return null; }),
        "GetUnackedRecords" => new(op, () => mux.GetUnackedRecords().Length,
            async () => (await mux.GetUnackedRecordsAsync()).Length),
        "Close" => new(op, () => { mux.Close(); return null; }, async () => { await mux.CloseAsync(); return null; }),
        _ => throw new ArgumentException(op),
    };

    private static Pair ProtoPair(string op, ProtoZerobusMultiplexedStream mux)
    {
        byte[] record = [0x08, 0x01];
        return op switch
        {
            "ProtoIngestRecord" => new(op, () => mux.IngestRecord(record), async () => await mux.IngestRecordAsync(record)),
            "ProtoIngestRecordSpan" => new(op, () => mux.IngestRecord(record.AsSpan()),
                async () => await mux.IngestRecordAsync(record)),
            "ProtoIngestRecords" => new(op, () => mux.IngestRecords([record, []]),
                async () => await mux.IngestRecordsAsync([record, []])),
            "ProtoIngestRecordsEmpty" => new(op, () => mux.IngestRecords([]), async () => await mux.IngestRecordsAsync([])),
            _ => throw new ArgumentException(op),
        };
    }

    // Each async call completes like its sync counterpart, and on a closed
    // mux faults with the same exception type, message and IsRetryable.
    [TestCase("IngestRecord")]
    [TestCase("IngestRecords")]
    [TestCase("WaitForMessageId")]
    [TestCase("Flush")]
    [TestCase("GetUnackedRecords")]
    [TestCase("Close")]
    [TestCase("ProtoIngestRecord")]
    [TestCase("ProtoIngestRecordSpan")]
    [TestCase("ProtoIngestRecords")]
    [TestCase("ProtoIngestRecordsEmpty")]
    public async Task SyncAndAsync_MatchOpenAndClosed(string op)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(10));
        using var sdk = CreateDefaultSdk(fixture);
        TypedZerobusMultiplexedStream mux;
        Pair pair;
        if (op.StartsWith("Proto", StringComparison.Ordinal))
        {
            // Opened through the async create, so one proto async create succeeds.
            var proto = await sdk.CreateProtoMultiplexedStreamAsync(
                TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1);
            (mux, pair) = (proto, ProtoPair(op, proto));
        }
        else
        {
            var json = CreateJson(sdk, 1);
            var acked = json.IngestRecord("{}");
            json.WaitForMessageId(acked);
            (mux, pair) = (json, JsonPair(op, json, acked));
        }
        using var _ = mux;

        // Open: an ingest returns the next ID on the single lane; the other
        // calls give the same result. GetUnackedRecords and Close close their mux, so
        // their async form runs on a second, still open mux.
        var sync = await Outcome(() => Task.FromResult(pair.Sync()));
        using var second = op is "GetUnackedRecords" or "Close" ? CreateJson(sdk, 1) : null;
        var openAsync = second is null ? pair.Async : JsonPair(op, second, 0).Async;
        if (second is not null)
            Assert.That(second.IsClosed(), Is.False, "the async row runs on an open mux");
        var async = await Outcome(openAsync);
        Assert.That((sync.Error, async.Error), Is.EqualTo(((Exception?)null, (Exception?)null)), "open");
        if (op.EndsWith("Empty", StringComparison.Ordinal))
            Assert.That((sync.Value, async.Value), Is.EqualTo(((object?)null, (object?)null)), "open: no ID");
        else if (op.Contains("Ingest"))
            Assert.That(Convert.ToInt64(async.Value), Is.EqualTo(Convert.ToInt64(sync.Value) + 1), "open: next ID");
        else
            Assert.That(async.Value, Is.EqualTo(sync.Value), "open");
        if (op == "Close")
            Assert.That(second!.IsClosed(), Is.True, "CloseAsync closed the open mux");

        mux.Close();
        sync = await Outcome(() => Task.FromResult(pair.Sync()));
        async = await Outcome(pair.Async);
        Assert.That(async.Error?.GetType(), Is.EqualTo(sync.Error?.GetType()), "closed: exception type");
        Assert.That(async.Error?.Message, Is.EqualTo(sync.Error?.Message), "closed: message");
        Assert.That((async.Error as ZerobusException)?.IsRetryable, Is.EqualTo((sync.Error as ZerobusException)?.IsRetryable),
            "closed: IsRetryable");
        if (sync.Error is null)
            Assert.That(async.Value, Is.EqualTo(sync.Value), "closed");
    }

    [Test]
    public async Task PendingCreateSurvivesCancellationAndSdkDisposalAfterSubmission()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "mux", WaitForSignal = release.Task },
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        var create = sdk.CreateJsonMultiplexedStreamAsync(TestTableName, Auth, 1, cancellationToken: cts.Token);
        cts.Cancel();
        sdk.Dispose();
        var dispose = sdk.DisposeAsync();
        try
        {
            Assert.That(create.IsCompleted, Is.False);
            Assert.That(dispose.IsCompletedSuccessfully, Is.True, "The admitted create retains the SDK handle independently.");
            Assert.ThrowsAsync<ObjectDisposedException>(async () =>
                await sdk.CreateJsonMultiplexedStreamAsync(TestTableName, Auth, 1));
        }
        finally
        {
            release.TrySetResult();
        }
        await using var mux = await create.WaitAsync(Bound);
        await dispose.AsTask().WaitAsync(Bound);
        for (int i = 0; i < 2; i++) mux.IngestRecord("{}");
        await mux.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }

    // Dispose waits for a pending async call before it frees the handle. The mock has no gate, so a delayed ack holds the flush.
    [Test]
    [NonParallelizable]
    public async Task Dispose_WaitsForPendingAsyncCall()
    {
        const int ackDelayMs = 2_000;
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(1, ackDelayMs));
        using var sdk = CreateDefaultSdk(fixture);
        var mux = CreateJson(sdk, 1);

        var id = mux.IngestRecord("{}");
        using var cts = new CancellationTokenSource();
        // Cover native tasks and cancelable waits (which may have separate tasks).
        Task[] calls =
        [
            mux.WaitForMessageIdAsync(id),
            mux.FlushAsync(),
            mux.WaitForMessageIdAsync(id, cts.Token),
            mux.FlushAsync(cts.Token),
        ];
        Assert.That(calls.All(call => !call.IsCompleted), Is.True, "precondition: the ack is still pending");

        // Capture the public tasks' states on the disposing thread. An await
        // between Dispose and the check would let a late continuation catch up.
        var dispose = Task.Run(() =>
        {
            mux.Dispose();
            return calls.Select(call => call.Status).ToArray();
        });
        Assert.That(await dispose.WaitAsync(Bound), Is.All.EqualTo(TaskStatus.RanToCompletion));
    }

    // Dispose waits for a pending GetUnackedRecordsAsync to complete: its
    // completion copies the records after the native call let go of the
    // stream, so only the .NET drain makes Dispose wait for that copy (the
    // native close doesn't). Test a cancelable wait and a direct wait.
    [TestCase(false)]
    [TestCase(true)]
    [NonParallelizable]
    public async Task Dispose_WaitsForPendingUnackedCopy(bool cancelable)
    {
        const int records = 2_000;
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        // No acks: the recovery's flush times out after 500 ms, then the
        // records (about 20 MB) are copied out.
        var mux = sdk.CreateProtoMultiplexedStream(
            TestTableName, TestDescriptor.CreateTestDescriptorProto(), Auth, 1, new MultiplexedStreamOptions
            {
                // In-flight room for every record: the mock acks none of them.
                Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(500), MaxInflightRequests = records + 100 },
            });
        var payload = new byte[10_000];
        for (var i = 0; i < records; i++)
            mux.IngestRecord(payload);

        using var cts = new CancellationTokenSource();
        var unacked = mux.GetUnackedRecordsAsync(cancelable ? cts.Token : default);
        Assert.That(unacked.IsCompleted, Is.False, "precondition: the recovery is pending");
        // Its state at the moment Dispose returns, before any await.
        var dispose = Task.Run(() =>
        {
            mux.Dispose();
            return unacked.IsCompleted;
        });
        Assert.That(await dispose.WaitAsync(Bound), Is.True, "Dispose returned before the pending recovery completed");
        Assert.That((await unacked).Length, Is.EqualTo(records));
    }

    [Test]
    [NonParallelizable]
    public async Task DisposeInsideRecoveryContinuation_DoesNotWaitForItself()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        using var sdk = CreateDefaultSdk(fixture);
        var mux = sdk.CreateJsonMultiplexedStream(TestTableName, Auth, 1, new MultiplexedStreamOptions
        {
            Options = CreateDefaultOptions() with { FlushTimeout = TimeSpan.FromMilliseconds(500) },
        });
        mux.IngestRecord("{}");
        using var cts = new CancellationTokenSource();
        var recovery = mux.GetUnackedRecordsAsync(cts.Token);
        Assert.That(recovery.IsCompleted, Is.False, "precondition: recovery is pending");
        // JSON decoding completes synchronously on the native task's continuation.
        // A caller can dispose as soon as the cancelable wait completes.
        var dispose = recovery.ContinueWith(_ => mux.Dispose(), CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously, TaskScheduler.Default);
        await dispose.WaitAsync(Bound);
        Assert.That(await recovery, Is.EqualTo(new[] { "{}" }));
    }

    // Concurrent sync and async ingests share one mux; then async ingests
    // race a close or dispose, and every call started after it returned
    // fails: ObjectDisposedException after a dispose, the closed
    // ZerobusException after a close.
    [TestCase("DisposeAsync")]
    [TestCase("Close")]
    [TestCase("CloseAsync")]
    [NonParallelizable]
    public async Task CloseOrDispose_RacesConcurrentCalls(string teardown)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName, AckResponses(300));
        using var sdk = CreateDefaultSdk(fixture);
        var mux = CreateJson(sdk, 1);

        var ids = new ConcurrentBag<long>();
        var threads = Enumerable.Range(0, 4).Select(_ => new Thread(() => ids.Add(mux.IngestRecord("{}")))).ToList();
        threads.ForEach(t => t.Start());
        var asyncIds = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => mux.IngestRecordAsync("{}")));
        threads.ForEach(t => t.Join(Bound));
        foreach (var id in asyncIds)
            ids.Add(id);
        Assert.That(ids.Distinct().Count(), Is.EqualTo(8), "8 concurrent ingests get distinct IDs");

        var clock = Stopwatch.StartNew();
        var disposed = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = new ConcurrentBag<(long StartedTicks, Exception? Error)>();
        var startedCalls = 0;
        async Task Call()
        {
            Interlocked.Increment(ref startedCalls);
            var startedTicks = clock.ElapsedTicks;
            try
            {
                await mux.IngestRecordAsync("{}");
                calls.Add((startedTicks, null));
            }
            catch (Exception ex)
            {
                calls.Add((startedTicks, ex));
            }
        }
        async Task Producer()
        {
            for (var i = 0; i < 25; i++)
            {
                await Call();
                await Task.Delay(5);
            }
            // One more call, certainly after DisposeAsync returned.
            await disposed.Task.WaitAsync(Bound);
            await Call();
        }
        var producers = Enumerable.Range(0, 8).Select(_ => Task.Run(Producer)).ToArray();
        // Tear down while the producers are running: once some calls started.
        var deadline = DateTime.UtcNow + Bound;
        while (Volatile.Read(ref startedCalls) < 8 && DateTime.UtcNow < deadline)
            await Task.Yield();
        Assert.That(Volatile.Read(ref startedCalls), Is.GreaterThanOrEqualTo(8), "calls started before the teardown");
        var teardownTask = teardown switch
        {
            "DisposeAsync" => mux.DisposeAsync().AsTask(),
            "Close" => Task.Run(mux.Close),
            _ => mux.CloseAsync(),
        };
        await teardownTask.WaitAsync(Bound);
        var disposedTicks = clock.ElapsedTicks;
        disposed.SetResult(disposedTicks);
        await Task.WhenAll(producers).WaitAsync(Bound);

        var after = calls.Where(c => c.StartedTicks > disposedTicks).ToList();
        Assert.That(after, Is.Not.Empty, $"no call started after {teardown} returned");
        var expected = teardown == "DisposeAsync" ? typeof(ObjectDisposedException) : typeof(ZerobusException);
        Assert.That(after.Select(c => c.Error?.GetType()), Is.All.EqualTo(expected),
            $"a call started after {teardown} returned");
        if (teardown != "DisposeAsync")
            mux.Dispose();
    }
}
