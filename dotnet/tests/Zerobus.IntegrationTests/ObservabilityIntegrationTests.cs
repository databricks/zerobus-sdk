using System.Diagnostics.Metrics;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture, NonParallelizable]
public class ObservabilityIntegrationTests : IntegrationTestBase
{
    [Test]
    public async Task RowStreamStatsAreAvailableAfterCloseCompletes()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stats-during-close"),
            new MockResponse { Type = MockResponseType.RecordAck, AckUpToOffset = 0, WaitForSignal = ack.Task },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        var offset = stream.IngestRecords(["{}", "{}"]);
        var close = stream.CloseAsync();
        var snapshot = Task.Run(stream.GetStats);
        try
        {
            Assert.That(close.IsCompleted, Is.False);
            Assert.That(snapshot.IsCompleted, Is.False);
        }
        finally
        {
            ack.TrySetResult();
        }
        await close.WaitAsync(TimeSpan.FromSeconds(30));
        var stats = await snapshot.WaitAsync(TimeSpan.FromSeconds(30));
        Assert.That(stats.RecordsInFlight, Is.Zero);
        Assert.That(stats.LastAcknowledgedOffset, Is.EqualTo(offset));
        stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => stream.GetStats());
    }

    [Test]
    public async Task SnapshotsAndMeterCountRecordsAndBytesInABatch()
    {
        var measurements = new Dictionary<string, long>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (instrument, owner) =>
        {
            if (instrument.Meter.Name == "Databricks.Zerobus") owner.EnableMeasurementEvents(instrument);
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => measurements[instrument.Name] = value);
        listener.Start();

        await using var fixture = await MockServerFixture.StartAsync();
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stats"),
            new MockResponse { Type = MockResponseType.RecordAck, AckUpToOffset = 0, WaitForSignal = ack.Task },
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        var initial = stream.GetStats();
        Assert.That(initial.RecordsInFlight, Is.Zero);
        Assert.That(initial.LastAcknowledgedOffset, Is.Null);
        Assert.That(initial.LastError, Is.Null);
        Assert.That(initial.LastErrorTimestamp, Is.Null);
        Assert.That(initial.LastErrorRetryDelay, Is.Null);
        Assert.That(initial.Reconnects, Is.Zero);
        listener.RecordObservableInstruments();
        var before = new Dictionary<string, long>(measurements);
        long Delta(string name) => measurements["zerobus." + name] - before["zerobus." + name];

        long offset;
        try
        {
            offset = stream.IngestRecords(["{}", "{}"]) ?? throw new InvalidOperationException("Nonempty batch returned no offset.");
            Assert.That(stream.GetStats().RecordsInFlight, Is.EqualTo(2));
            listener.RecordObservableInstruments();
            Assert.That(Delta("records.in_flight"), Is.EqualTo(2));
            Assert.That(Delta("records.acknowledged"), Is.Zero);
        }
        finally
        {
            ack.TrySetResult();
        }

        stream.Flush();
        var stats = stream.GetStats();
        Assert.That(stats.RecordsInFlight, Is.Zero);
        Assert.That(stats.LastAcknowledgedOffset, Is.EqualTo(offset));
        listener.RecordObservableInstruments();
        Assert.That(Delta("records.sent"), Is.EqualTo(2));
        Assert.That(Delta("bytes.sent"), Is.EqualTo(4));
        Assert.That(Delta("records.acknowledged"), Is.EqualTo(2));
        Assert.That(Delta("bytes.acknowledged"), Is.EqualTo(4));
        Assert.That(Delta("records.in_flight"), Is.Zero);
        Assert.That(Delta("reconnects"), Is.Zero);
        Assert.That(Delta("errors"), Is.Zero);
        stream.Close();
        Assert.That(stream.GetStats().LastAcknowledgedOffset, Is.EqualTo(offset));
        stream.Dispose();
        Assert.Throws<ObjectDisposedException>(() => stream.GetStats());
    }

    [Test]
    public async Task FailedStreamRetainsTypedErrorAcrossReads()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("stats-error"),
            MockResponses.ErrorResponse(StatusCode.Unavailable, "record rejected"),
        ]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(TestTableName), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        var error = Assert.Throws<ZerobusException>(stream.Flush)!;
        var stats = stream.GetStats();
        Assert.That(stats.RecordsInFlight, Is.EqualTo(2));
        Assert.That(stats.LastErrorTimestamp, Is.Not.Null);
        Assert.That(stats.LastError!.RawMessage, Is.EqualTo(error.RawMessage));
        Assert.That(stats.LastError.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(error.GrpcCode, Is.Not.Null);
        Assert.That(stats.LastError.GrpcCode, Is.EqualTo(error.GrpcCode));
        Assert.That(stream.GetStats().LastError!.RawMessage, Is.EqualTo(stats.LastError.RawMessage));
    }
}
