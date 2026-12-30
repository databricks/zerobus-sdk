#pragma warning disable ZEROBUS0001
using System.Reflection;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class RecreateReplayIntegrationTests : IntegrationTestBase
{
    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;
    private static readonly FieldInfo DisposedField = typeof(StreamLifetime).GetField("_disposed", Private)!;

    private static StreamLifetime Lifetime(ZerobusStream stream) =>
        (StreamLifetime)typeof(ZerobusStream).GetField("_lifetime", Private)!.GetValue(stream)!;

    [TestCase(false)]
    [TestCase(true)]
    public async Task DisposeDuringRecreateReturnsReplayedRecords(bool asyncRecreate)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.Unavailable, "ack failure"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "replacement", WaitForSignal = gate.Task },
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        original.IngestRecords(["""{"id":0}""", """{"id":1}"""]);
        Assert.Throws<ZerobusException>(() => original.Flush());
        var unacked = original.GetUnackedRecords();
        Assert.That(unacked, Has.Length.EqualTo(2));
        var writesBeforeReplay = fixture.MockServer.GetWriteCount();
        var recreate = asyncRecreate
            ? sdk.RecreateStreamAsync(original)
            : Task.Run(() => sdk.RecreateStream(original));
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            var dispose = Task.Run(original.Dispose);
            await WaitUntilAsync(() => (int)DisposedField.GetValue(Lifetime(original.InnerStream))! != 0);
            gate.TrySetResult();
            using var recreated = await recreate.WaitAsync(TimeSpan.FromSeconds(10));
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            recreated.Flush();
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(writesBeforeReplay + (ulong)unacked.Length));
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [Test]
    public async Task InterruptedSyncRecreate_ReturnsReplacementAndKeepsInterruptPending()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("interrupt_source"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "interrupt_replacement", WaitForSignal = gate.Task },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var source = sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "source must close first");

        JsonZerobusStream? replacement = null;
        Exception? recreateError = null;
        var interruptPending = false;
        var recreateDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new Thread(() =>
        {
            try
            {
                replacement = sdk.RecreateStream(source);
                // The re-raised interrupt must still be pending after the handoff.
                try { Thread.Sleep(50); }
                catch (ThreadInterruptedException) { interruptPending = true; }
            }
            catch (Exception ex) { recreateError = ex; }
            finally { recreateDone.SetResult(); }
        })
        { IsBackground = true };
        worker.Start();
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            worker.Interrupt();
            gate.TrySetResult();
            await recreateDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
            worker.Join(TimeSpan.FromSeconds(10));
            Assert.That(recreateError, Is.Null,
                $"the interrupted recreate must still return the replacement: {recreateError}");
            Assert.That(replacement, Is.Not.Null);
            Assert.That(interruptPending, Is.True, "the thread's interrupt must stay pending after the recreate");
            replacement!.Dispose();
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [Test]
    public async Task InterruptedSyncRecreate_NativeFailure_ReleasesClaimAndKeepsInterruptPending()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("interrupt_failure_source"),
            new MockResponse
            {
                Type = MockResponseType.Error,
                GrpcStatusCode = Grpc.Core.StatusCode.Unavailable,
                GrpcMessage = "recreate failed",
                WaitForSignal = gate.Task,
            },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var source = sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        await WaitForActiveStreamsAsync(fixture.MockServer, 0, "source must close first");

        Exception? recreateError = null;
        var interruptPending = false;
        var recreateDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var worker = new Thread(() =>
        {
            try
            {
                _ = sdk.RecreateStream(source);
            }
            catch (Exception ex) { recreateError = ex; }
            finally
            {
                // The re-raised interrupt must still be pending after the recreate failed.
                try { Thread.Sleep(50); }
                catch (ThreadInterruptedException) { interruptPending = true; }
                recreateDone.SetResult();
            }
        })
        { IsBackground = true };
        worker.Start();
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            worker.Interrupt();
            gate.TrySetResult();
            await recreateDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
            worker.Join(TimeSpan.FromSeconds(10));
            Assert.That(recreateError, Is.InstanceOf<ZerobusException>(),
                $"the failed recreate must report the server error: {recreateError}");
            Assert.That(((ZerobusException)recreateError!).IsRetryable, Is.True);
            Assert.That(interruptPending, Is.True, "the thread's interrupt must stay pending after the failed recreate");
            // The failed recreate must have released its claim, so the source can be recreated again.
            using var retried = await Task.Run(() => sdk.RecreateStream(source)).WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [Test]
    public async Task ConcurrentRecreatesReplayUnackedRecordsOnlyOnce()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("original"),
            MockResponses.ErrorResponse(Grpc.Core.StatusCode.Unavailable, "ack failure"),
            new MockResponse { Type = MockResponseType.CreateStream, StreamId = "replacement", WaitForSignal = gate.Task },
            MockResponses.RecordAckResponse(0), MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var original = sdk.CreateJsonStream(new TableProperties(TestTableName),
            StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        original.IngestRecords(["""{"id":0}""", """{"id":1}"""]);
        Assert.Throws<ZerobusException>(() => original.Flush());
        var unacked = original.GetUnackedRecords();
        Assert.That(unacked, Has.Length.EqualTo(2));
        var writesBeforeReplay = fixture.MockServer.GetWriteCount();
        var first = sdk.RecreateStreamAsync(original);
        try
        {
            await WaitUntilAsync(() => fixture.MockServer.GetStreamCreateCount() >= 2);
            // A second recreate of a source that is already being recreated fails at once.
            var second = sdk.RecreateStreamAsync(original);
            var ex = Assert.ThrowsAsync<ZerobusException>(async () => await second.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.EqualTo(2));
            gate.TrySetResult();
            using var result = await first.WaitAsync(TimeSpan.FromSeconds(10));
            result.Flush();
            Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.EqualTo(2));
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(writesBeforeReplay + (ulong)unacked.Length));
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    private static async Task WaitUntilAsync(Func<bool> condition)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (!condition()) await Task.Delay(10, timeout.Token);
    }
}
