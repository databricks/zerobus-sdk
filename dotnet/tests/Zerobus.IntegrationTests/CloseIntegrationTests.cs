using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class CloseIntegrationTests : IntegrationTestBase
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task ClosingRejectsNewIngestBeforeAck(bool asynchronous)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("blocked-close"),
            new MockResponse { Type = MockResponseType.RecordAck, AckUpToOffset = 0, WaitForSignal = gate.Task },
        ]);

        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        var flush = stream.FlushAsync();
        var close = asynchronous ? stream.CloseAsync() : Task.Run(stream.Close);
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            while (!stream.IsClosed()) await Task.Delay(10, timeout.Token);
            var failedSend = Task.Run(() => stream.IngestRecord("{}"));
            var error = Assert.ThrowsAsync<ZerobusException>(async () => await failedSend.WaitAsync(timeout.Token));
            Assert.That(error!.RawMessage, Is.EqualTo("The stream is closing or closed."));
            Assert.That(error.IsRetryable, Is.False);
            Assert.ThrowsAsync<ZerobusException>(async () => await stream.IngestRecordsAsync(["{}"]));
            Assert.That(close.IsCompleted, Is.False);
            var dispose = stream.DisposeAsync().AsTask();
            Assert.That(dispose.IsCompleted, Is.False);
            gate.TrySetResult();
            await Task.WhenAll(close, flush, dispose).WaitAsync(timeout.Token);
        }
        finally
        {
            gate.TrySetResult();
        }
    }

    [TestCase(false, false)]
    [TestCase(true, false)]
    [TestCase(false, true)]
    [TestCase(true, true)]
    public async Task FailedFlushIsReportedByExplicitCloseOnly(bool asynchronous, bool explicitClose)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("failed-close"),
            MockResponses.ErrorResponse(StatusCode.Unavailable, "record rejected"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        var flush = Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync());
        Assert.That(flush!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(flush.GrpcCode, Is.EqualTo((int)StatusCode.Unavailable));
        if (explicitClose)
        {
            if (asynchronous)
                Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync());
            else
                Assert.Throws<ZerobusException>(stream.Close);
            Assert.That(stream.GetUnackedRecords(), Has.Length.EqualTo(2));
        }
        if (asynchronous)
            await stream.DisposeAsync();
        else
            stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => stream.IngestRecord("{}"));
    }

    [Test]
    public async Task NullBatchElementsFailBeforeSchedulingAndLeaveStreamUsable()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("null-batch"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateStream(CreateTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        var empty = Assert.Throws<ArgumentException>(() => stream.IngestRecords(Array.Empty<string>()));
        Assert.That(empty!.Message, Does.StartWith("A batch must contain at least one record."));
        Assert.ThrowsAsync<ArgumentException>(async () => await stream.IngestRecordsAsync(Array.Empty<byte[]>()));
        byte[][] proto = [[1], null!];
        string[] json = ["{}", null!];
        Assert.Throws<ArgumentException>(() => stream.IngestRecords(proto));
        Assert.Throws<ArgumentException>(() => stream.IngestRecords(json));
        Assert.ThrowsAsync<ArgumentException>(async () => await stream.IngestRecordsAsync(proto));
        Assert.ThrowsAsync<ArgumentException>(async () => await stream.IngestRecordsAsync(json));
        await stream.IngestRecordsAsync(new byte[][] { [1], [2] });
        await stream.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }
}
