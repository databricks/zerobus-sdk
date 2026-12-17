using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class CancellationIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task CanceledOperationsDoNotTransferOwnershipOrQueueRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("canceled"), MockResponses.RecordAckResponse(0),
        ]);
        await using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        var options = CreateDefaultOptions();
        var canceled = new CancellationToken(true);
        Assert.That(sdk.CreateJsonStreamAsync(TestTableName, auth, options, canceled).IsCanceled, Is.True);
        Assert.That(fixture.MockServer.GetStreamCreateCount(), Is.Zero);

        var padded = TestDescriptor.CreateTestDescriptorProto().Prepend((byte)0).ToArray();
        ReadOnlyMemory<byte> descriptor = padded.AsMemory(1);
        await using var stream = await sdk.CreateProtoStreamAsync(TestTableName, descriptor, auth, options);
        Assert.That(stream.IngestRecordAsync([1], canceled).IsCanceled, Is.True);
        Assert.That(stream.IngestRecordsAsync([[1]], canceled).IsCanceled, Is.True);
        Assert.That(stream.FlushAsync(canceled).IsCanceled, Is.True);
        Assert.That(stream.CloseAsync(canceled).IsCanceled, Is.True);
        Assert.That(stream.IsClosed(), Is.False);
        Assert.That(stream.IngestRecordAsync(null!).IsFaulted, Is.True);
        await stream.IngestRecordsAsync([[1], [2]], CancellationToken.None);
        await stream.FlushAsync();
        await stream.CloseAsync();
        Assert.That(sdk.RecreateStreamAsync(stream, canceled).IsCanceled, Is.True);
        Assert.That(stream.GetUnackedRecords(), Is.Empty);
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }

    [Test]
    public async Task CanceledFlushDoesNotReleaseNativeStreamOrDiscardData()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("gated"),
            new MockResponse { Type = MockResponseType.RecordAck, AckUpToOffset = 0, WaitForSignal = gate.Task },
        ]);
        await using var sdk = CreateDefaultSdk(fixture);
        await using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        using var cancellation = new CancellationTokenSource();
        try
        {
            stream.IngestRecords(["{}", "{}"]);
            var flush = stream.FlushAsync(cancellation.Token);
            cancellation.Cancel();
            Assert.CatchAsync<OperationCanceledException>(async () => await flush);
            var dispose = stream.DisposeAsync().AsTask();
            Assert.That(dispose.IsCompleted, Is.False);
            gate.TrySetResult();
            await dispose.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
        }
        finally
        {
            gate.TrySetResult();
        }
    }
}
