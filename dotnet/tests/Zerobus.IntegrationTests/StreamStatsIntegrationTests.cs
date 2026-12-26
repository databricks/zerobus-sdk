#pragma warning disable ZEROBUS0001 // Exercise legacy untyped stream APIs.
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamStatsIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task TypedStream_GetStats_ReportsAckedOffsetAfterFlushAndAfterClose()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stats_typed"),
            MockResponses.RecordAckResponse(1),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        var stream = sdk.CreateJsonStream(
            new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());

        var initial = stream.GetStats();
        Assert.That(initial.RecordsInFlight, Is.Zero);
        Assert.That(initial.LastAckedOffset, Is.Null);
        Assert.That(initial.Reconnects, Is.Zero);
        Assert.That(initial.LastError, Is.Null);

        foreach (var record in new[] { "{\"id\":1}", "{\"id\":2}" })
            stream.IngestRecord(record);
        stream.Flush();

        var flushed = stream.GetStats();
        Assert.That(flushed.RecordsInFlight, Is.Zero);
        Assert.That(flushed.LastAckedOffset, Is.EqualTo(1));
        Assert.That(flushed.LastError, Is.Null);

        stream.Close();
        var closed = stream.GetStats();
        Assert.That(closed.LastAckedOffset, Is.EqualTo(1));

        stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => stream.GetStats());
    }

    [Test]
    public async Task UntypedStream_GetStats_ReportsServerErrorAndUnackedRecords()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stats_error"),
            MockResponses.ErrorResponse(StatusCode.Internal, "ack failure"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateStream(
            CreateTableProperties(), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());

        _ = stream.IngestRecord("unacked"u8.ToArray());
        var ex = Assert.Throws<ZerobusException>(() => stream.Flush());

        var stats = stream.GetStats();
        Assert.That(stats.LastAckedOffset, Is.Null);
        Assert.That(stats.RecordsInFlight, Is.EqualTo(1UL));
        Assert.That(stats.LastError, Is.Not.Null);
        Assert.That(stats.LastError!.ErrorCode, Is.EqualTo(ex!.ErrorCode));
        Assert.That(stats.LastError.GrpcCode, Is.EqualTo((int)StatusCode.Internal));
        Assert.That(stats.LastError.IsRetryable, Is.EqualTo(ex.IsRetryable));
        Assert.That(stats.LastError.Timestamp, Is.GreaterThan(DateTimeOffset.UnixEpoch));
        Assert.That(stats.LastError.Message, Is.Not.Empty);
    }
}
