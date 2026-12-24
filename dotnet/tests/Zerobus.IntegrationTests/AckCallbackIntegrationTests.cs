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

        public void OnAck(long offset)
        {
            Acks.Enqueue(offset);
            OnAckHook?.Invoke(offset);
        }

        public void OnError(long offset, string message) => Errors.Enqueue((offset, message));
    }

    // Hang guard only: waits for a condition with a generous deadline, and never asserts elapsed time.
    private static async Task WaitUntilAsync(Func<bool> condition, string becauseMessage)
    {
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
        while (!condition() && DateTime.UtcNow < deadline)
            await Task.Delay(20);
        Assert.That(condition(), Is.True, becauseMessage);
    }

    [Test]
    public async Task OnAck_DeliversOffsetsInOrderAfterFlush()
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

        await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        for (var i = 0; i < recordCount; i++)
            _ = stream.IngestRecord($"{{\"id\":{i}}}");
        await stream.FlushAsync();

        await WaitUntilAsync(() => callback.Acks.Contains(recordCount - 1), "The last offset was not acknowledged to the callback.");
        var offsets = callback.Acks.ToArray();
        Assert.That(offsets, Is.Ordered);
        Assert.That(offsets.Last(), Is.EqualTo(recordCount - 1));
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
        var callback = new RecordingAckCallback
        {
            OnAckHook = offset =>
            {
                if (offset == 0)
                    throw new InvalidOperationException("callback failure on purpose");
            },
        };
        var options = CreateDefaultOptions() with { AckCallback = callback };

        await using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        for (var i = 0; i < 3; i++)
            _ = stream.IngestRecord($"{{\"id\":{i}}}");
        await stream.FlushAsync();

        await WaitUntilAsync(() => callback.Acks.Contains(2), "Acks after the throwing callback were not delivered.");
        Assert.That(callback.Acks.ToArray(), Is.Ordered);
    }

    [Test]
    public async Task OnAck_KeepsCallbackAliveAfterGarbageCollection()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_gc"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var (stream, weakCallback) = CreateStreamWithOnlyNativeReference(sdk);

        await using (stream)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();

            Assert.That(weakCallback.IsAlive, Is.True, "The callback was collected while the stream still uses it.");

            _ = stream.IngestRecord("{\"id\":0}");
            await stream.FlushAsync();

            var callback = (RecordingAckCallback?)weakCallback.Target;
            Assert.That(callback, Is.Not.Null);
            await WaitUntilAsync(() => callback!.Acks.Contains(0), "The callback did not run after garbage collection.");
        }
    }

    // The only strong reference to the callback is the one the native stream holds through the GCHandle.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (JsonZerobusStream Stream, WeakReference Callback) CreateStreamWithOnlyNativeReference(ZerobusSdk sdk)
    {
        var callback = new RecordingAckCallback();
        var options = CreateDefaultOptions() with { AckCallback = callback };
        var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        return (stream, new WeakReference(callback));
    }

    [Test]
    public async Task RecreatedStream_SharesAckCallback()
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

        var original = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), options);
        original.Close();
        await using var recreated = sdk.RecreateStream(original);
        _ = recreated.IngestRecord("{\"id\":0}");
        await recreated.FlushAsync();

        await WaitUntilAsync(() => callback.Acks.Contains(0), "The recreated stream did not use the ack callback.");
    }

    [Test]
    public async Task OnError_ReportsFailedOffsetWithCoreText()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("ack_error"),
            MockResponses.ErrorResponse(StatusCode.Internal, "injected server failure"),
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
        // The core reports the closed stream with the server status code.
        Assert.That(error.Message, Does.StartWith("Stream is closed: code: 'Internal error'"));
    }
}
