#pragma warning disable ZEROBUS0001 // Exercise the untyped batch compatibility API.
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
public class CloseIntegrationTests : IntegrationTestBase
{
    [TestCase(false)]
    [TestCase(true)]
    public async Task FailedStreamWithUnacknowledgedRecordsReportsCloseFailure(bool asynchronous)
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("failed-close"),
            MockResponses.ErrorResponse(StatusCode.Internal, "record rejected"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        var flushError = Assert.ThrowsAsync<ZerobusException>(async () => await stream.FlushAsync())!;
        var closeError = asynchronous
            ? Assert.ThrowsAsync<ZerobusException>(async () => await stream.CloseAsync())!
            : Assert.Throws<ZerobusException>(stream.Close)!;
        Assert.That(closeError.ErrorCode, Is.EqualTo(flushError.ErrorCode));
        Assert.That(closeError.GrpcCode, Is.EqualTo(flushError.GrpcCode));
        Assert.That(stream.GetUnackedRecords(), Has.Length.EqualTo(2));
        // The failure was observed, so later close and disposal succeed.
        stream.Close();
        await stream.DisposeAsync();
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
        byte[][] proto = [[1], null!];
        string[] json = ["{}", null!];
        Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(proto));
        Assert.Throws<ArgumentNullException>(() => stream.IngestRecords(json));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(proto));
        Assert.Throws<ArgumentNullException>(() => _ = stream.IngestRecordsAsync(json));
        await stream.IngestRecordsAsync(new byte[][] { [1], [2] });
        await stream.FlushAsync();
        Assert.That(fixture.MockServer.GetWriteCount(), Is.EqualTo(2));
    }
}
