#pragma warning disable ZEROBUS0001 // Exercise the untyped stream APIs where they are the only option.
using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class AckCallbackIntegrationTests : IntegrationTestBase
{
    private sealed class RecordingAckCallback : IAckCallback
    {
        public ConcurrentQueue<long> Acks { get; } = new();
        public ConcurrentQueue<(long Offset, string Message)> Errors { get; } = new();
        public Action<long>? OnAckHook { get; set; }
        public Action<long, string>? OnErrorHook { get; set; }

        public void OnAck(long offset)
        {
            Acks.Enqueue(offset);
            OnAckHook?.Invoke(offset);
        }

        public void OnError(long offset, string message)
        {
            Errors.Enqueue((offset, message));
            OnErrorHook?.Invoke(offset, message);
        }
    }

    // Hang guard only: waits for a condition with a generous deadline, and never asserts elapsed time.
    private static async Task WaitUntilAsync(Func<bool> condition, string becauseMessage)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (!condition() && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.That(condition(), Is.True, becauseMessage);
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task OnAck_DeliversOffsetsInOrderAfterFlush(bool useAsyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        const int recordCount = 5;
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_order"),
            .. Enumerable.Range(0, recordCount).Select(i => MockResponses.RecordAckResponse(i)),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new RecordingAckCallback();
        var options = CreateDefaultOptions() with { AckCallback = callback };

        await using var stream = useAsyncCreate
            ? await sdk.CreateJsonStreamAsync(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                options)
            : sdk.CreateJsonStream(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                options);
        for (var i = 0; i < recordCount; i++)
            _ = stream.IngestRecord($"{{\"id\":{i}}}");
        await stream.FlushAsync();
        await stream.DisposeAsync();

        Assert.That(callback.Acks.ToArray(), Is.EqualTo(new long[] { 0, 1, 2, 3, 4 }));
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task OnAck_DeliversOffsetsForAvroStreamAfterFlush(bool useAsyncCreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        const int recordCount = 3;
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_avro"),
            .. Enumerable.Range(0, recordCount).Select(i => MockResponses.RecordAckResponse(i)),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new RecordingAckCallback();
        var options = CreateDefaultOptions() with { AckCallback = callback };
        var table = new TableProperties(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema };

        await using var stream = useAsyncCreate
            ? await sdk.CreateAvroStreamAsync(table, StreamAuth.Headers(new TestHeadersProvider()), options)
            : sdk.CreateAvroStream(table, StreamAuth.Headers(new TestHeadersProvider()), options);
        for (var i = 0; i < recordCount; i++)
            _ = stream.IngestRecord(AvroTestDatum.Encode(i, "test"));
        await stream.FlushAsync();
        await stream.DisposeAsync();

        Assert.That(callback.Acks.ToArray(), Is.EqualTo(new long[] { 0, 1, 2 }));
    }

    [Test]
    public async Task OnAck_ExceptionIsContained_AndLaterAcksStillArrive()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_throws"),
            MockResponses.RecordAckResponse(0),
            MockResponses.RecordAckResponse(1),
            MockResponses.RecordAckResponse(2),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var throwingCallbackCalls = 0;
        var callback = new RecordingAckCallback
        {
            OnAckHook = offset =>
            {
                if (offset == 0)
                {
                    Interlocked.Increment(ref throwingCallbackCalls);
                    throw new InvalidOperationException("callback failure on purpose");
                }
            },
        };
        var options = CreateDefaultOptions() with { AckCallback = callback };

        await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        for (var i = 0; i < 3; i++)
            _ = stream.IngestRecord($"{{\"id\":{i}}}");
        await stream.FlushAsync();
        await stream.DisposeAsync();

        Assert.Multiple(() =>
        {
            Assert.That(callback.Acks.ToArray(), Is.EqualTo(new long[] { 0, 1, 2 }));
            Assert.That(Volatile.Read(ref throwingCallbackCalls), Is.EqualTo(1));
        });
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task RecreatedStream_SharesAckCallback(bool useAsyncCreateAndRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_recreate_first"),
            MockResponses.CreateStreamResponse("ack_recreate_second"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new RecordingAckCallback();
        var options = CreateDefaultOptions() with { AckCallback = callback };

        var original = useAsyncCreateAndRecreate
            ? await sdk.CreateJsonStreamAsync(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                options)
            : sdk.CreateJsonStream(
                new TableProperties(TestTableName),
                StreamAuth.Headers(new TestHeadersProvider()),
                options);
        original.Close();
        await using var recreated = useAsyncCreateAndRecreate
            ? await sdk.RecreateStreamAsync(original)
            : sdk.RecreateStream(original);
        _ = recreated.IngestRecord("{\"id\":0}");
        await recreated.FlushAsync();

        await WaitUntilAsync(() => callback.Acks.Contains(0), "The recreated stream did not use the ack callback.");
    }

    [Test]
    public async Task FailedRecreate_ReleasesCallbackAndSourceCanRetry()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_recreate_failure"),
            MockResponses.ErrorResponse(StatusCode.Unavailable, "recreate unavailable"),
            MockResponses.CreateStreamResponse("ack_recreate_retry"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var weakCallback = FailRecreateAndRetry(sdk);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        Assert.That(weakCallback.IsAlive, Is.False, "The callback registration was not released.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference FailRecreateAndRetry(ZerobusSdk sdk)
    {
        var callback = new RecordingAckCallback();
        var weakCallback = new WeakReference(callback);
        var options = CreateDefaultOptions() with { AckCallback = callback };
        using var source = sdk.CreateJsonStream(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        source.Close();

        var ex = Assert.Throws<ZerobusException>(() => sdk.RecreateStream(source));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        Assert.That(ex.IsRetryable, Is.True);
        using (var retried = sdk.RecreateStream(source))
        {
            _ = retried.IngestRecord("{\"id\":0}");
            retried.Flush();
        }
        Assert.That(callback.Acks.ToArray(), Is.EqualTo(new long[] { 0 }));
        return weakCallback;
    }

    [Test]
    public async Task FailedAsyncCreate_ReleasesCallbackRegistration()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.ErrorResponse(StatusCode.Unavailable, "create unavailable")]);
        using var sdk = CreateDefaultSdk(fixture);
        var (create, weakCallback) = StartAsyncCreate(sdk, CancellationToken.None);

        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await create);
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        await AssertCollectedAsync(weakCallback, "The failed async create did not release the callback registration.");
    }

    [Test]
    public async Task CanceledAsyncCreate_ReleasesCallbackRegistration()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.CreateStreamResponse("ack_create_canceled", delayMs: 2000)]);
        using var sdk = CreateDefaultSdk(fixture);
        using var cts = new CancellationTokenSource();
        var (create, weakCallback) = StartAsyncCreate(sdk, cts.Token);
        await WaitForActiveStreamsAsync(fixture.MockServer, 1, "the native create must reach the server");
        cts.Cancel();

        Assert.CatchAsync<OperationCanceledException>(async () => await create);
        await WaitForActiveStreamsAsync(fixture.MockServer, 0,
            "the stream delivered to the canceled create must be disposed");
        await AssertCollectedAsync(weakCallback, "The canceled async create did not release the callback registration.");
    }

    [Test]
    public async Task FailedAvroCreate_ReleasesCallbackRegistration()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.ErrorResponse(StatusCode.Unavailable, "create unavailable")]);
        using var sdk = CreateDefaultSdk(fixture);
        var (weakCallback, error) = FailAvroCreate(sdk);

        Assert.That(error!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        await AssertCollectedAsync(weakCallback, "The failed sync Avro create did not release the callback registration.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference Callback, ZerobusException Error) FailAvroCreate(ZerobusSdk sdk)
    {
        var callback = new RecordingAckCallback();
        var weakCallback = new WeakReference(callback);
        var options = CreateDefaultOptions() with { AckCallback = callback };
        var table = new TableProperties(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema };

        var error = Assert.Throws<ZerobusException>(
            () => sdk.CreateAvroStream(table, StreamAuth.Headers(new TestHeadersProvider()), options));
        return (weakCallback, error!);
    }

    [Test]
    public async Task FailedAsyncAvroCreate_ReleasesCallbackRegistration()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
            [MockResponses.ErrorResponse(StatusCode.Unavailable, "create unavailable")]);
        using var sdk = CreateDefaultSdk(fixture);
        var (create, weakCallback) = StartAsyncAvroCreate(sdk);

        var ex = Assert.ThrowsAsync<ZerobusException>(async () => await create);
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.CreateStream));
        await AssertCollectedAsync(weakCallback, "The failed async Avro create did not release the callback registration.");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (Task<AvroZerobusStream> Create, WeakReference Callback) StartAsyncAvroCreate(ZerobusSdk sdk)
    {
        var callback = new RecordingAckCallback();
        var weakCallback = new WeakReference(callback);
        var options = CreateDefaultOptions() with { AckCallback = callback };
        var table = new TableProperties(TestTableName) { AvroSchema = AvroIntegrationTests.TestAvroSchema };
        var create = sdk.CreateAvroStreamAsync(table, StreamAuth.Headers(new TestHeadersProvider()), options);
        return (create, weakCallback);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (Task<JsonZerobusStream> Create, WeakReference Callback) StartAsyncCreate(
        ZerobusSdk sdk, CancellationToken cancellationToken)
    {
        var callback = new RecordingAckCallback();
        var weakCallback = new WeakReference(callback);
        var options = CreateDefaultOptions() with { AckCallback = callback };
        var create = sdk.CreateJsonStreamAsync(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options, cancellationToken);
        return (create, weakCallback);
    }

    // Hang guard only: collects until the callback is gone, with a generous deadline.
    private static async Task AssertCollectedAsync(WeakReference weakCallback, string becauseMessage)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (weakCallback.IsAlive && DateTime.UtcNow < deadline)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(20);
        }
        Assert.That(weakCallback.IsAlive, Is.False, becauseMessage);
    }

    [Test]
    public async Task OnError_ReportsFailedOffsetWithCoreText()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        // The mock sends this status text for errors after stream creation.
        const string statusText = "mock response indicated stop";
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_error"),
            MockResponses.ErrorResponse(StatusCode.Internal, statusText),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var callback = new RecordingAckCallback();
        var options = CreateDefaultOptions() with { AckCallback = callback };

        await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        _ = stream.IngestRecord("{\"id\":0}");
        try
        {
            await stream.FlushAsync();
        }
        catch (ZerobusException)
        {
            // The flush failure is expected; the callback must still report the error text.
        }

        await WaitUntilAsync(() => !callback.Errors.IsEmpty, "The callback did not report the failed record.");
        var error = callback.Errors.ToArray().First();
        Assert.That(error.Offset, Is.EqualTo(0L));
        Assert.That(error.Message, Is.Not.Empty.And.Contains(statusText));
    }

    [Test]
    public async Task OnError_SynchronousRecreateFailsWithBlockingInAckCallback()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_error_recreate"),
            MockResponses.ErrorResponse(StatusCode.Internal, "error callback recreate"),
            MockResponses.CreateStreamResponse("ack_error_recreate_replacement"),
        ]);
        var sdk = CreateDefaultSdk(fixture);
        var callbackResult = new TaskCompletionSource<Exception?>(TaskCreationOptions.RunContinuationsAsynchronously);
        JsonZerobusStream? source = null;
        JsonZerobusStream? replacement = null;
        var callback = new RecordingAckCallback
        {
            OnErrorHook = (_, _) =>
            {
                try
                {
                    replacement = sdk.RecreateStream(source!);
                    callbackResult.TrySetResult(null);
                }
                catch (Exception ex)
                {
                    callbackResult.TrySetResult(ex);
                }
            },
        };
        var options = CreateDefaultOptions() with { AckCallback = callback };
        source = sdk.CreateJsonStream(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        var callbackReturned = false;
        try
        {
            _ = source.IngestRecord("{\"id\":0}");
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            try
            {
                await source.FlushAsync(timeout.Token);
            }
            catch (ZerobusException)
            {
                // The flush failure is expected; OnError exercises the sync recreate guard.
            }

            var ex = await callbackResult.Task.WaitAsync(TimeSpan.FromSeconds(60));
            callbackReturned = true;
            Assert.That(ex, Is.TypeOf<ZerobusException>());
            Assert.That(((ZerobusException)ex!).ErrorCode, Is.EqualTo(ZerobusErrorCode.BlockingInAckCallback));
            Assert.That(((ZerobusException)ex!).RawMessage, Is.EqualTo(
                "Cannot recreate a stream synchronously from a native callback. Start RecreateStreamAsync on another thread and return from the callback without waiting for it."));
        }
        finally
        {
            // If the guard regresses on a single-worker runtime, the callback can be stuck
            // waiting for the recreate it scheduled. Do not block cleanup on that callback.
            if (callbackReturned)
            {
                if (replacement is not null)
                    await replacement.DisposeAsync();
                await source.DisposeAsync();
                sdk.Dispose();
            }
        }
    }
}
