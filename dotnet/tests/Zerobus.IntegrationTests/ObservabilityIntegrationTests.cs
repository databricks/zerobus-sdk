using System.Diagnostics.Metrics;
using Grpc.Core;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture, NonParallelizable]
public class ObservabilityIntegrationTests : IntegrationTestBase
{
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
        using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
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
            offset = stream.IngestRecords(["{}", "{}"]);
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
        using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        stream.IngestRecords(["{}", "{}"]);
        Assert.Throws<ZerobusException>(stream.Flush);
        var stats = stream.GetStats();
        Assert.That(stats.RecordsInFlight, Is.EqualTo(2));
        Assert.That(stats.LastErrorTimestamp, Is.Not.Null);
        Assert.That(stats.LastError!.RawMessage, Does.Contain("record rejected"));
        Assert.That(stats.LastError.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(stats.LastError.GrpcCode, Is.EqualTo((int)StatusCode.Unavailable));
        Assert.That(stream.GetStats().LastError!.RawMessage, Is.EqualTo(stats.LastError.RawMessage));
    }

    [Test]
    public async Task NativeLogsReachAnApplicationLoggerOffTheStreamWorker()
    {
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(TestTableName,
        [
            MockResponses.CreateStreamResponse("logging"),
            MockResponses.RecordAckResponse(0),
        ]);
        using var logger = new BlockingLogger();
        try
        {
            var operation = Task.Run(() =>
            {
                using var sdk = ZerobusSdk.CreateBuilder().Endpoint(fixture.ServerUrl).DisableTls().LoggerFactory(logger).Build();
                using var stream = sdk.CreateJsonStream(TestTableName, StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
                stream.IngestRecords(["{}", "{}"]);
                stream.Flush();
            });
            string message = await logger.Received.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.That(message, Does.Contain("databricks_zerobus_ingest_sdk"));
            await operation.WaitAsync(TimeSpan.FromSeconds(10));
        }
        finally
        {
            logger.Release.TrySetResult();
        }
    }

    private sealed class BlockingLogger : ILoggerFactory, ILogger
    {
        internal TaskCompletionSource<string> Received { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public ILogger CreateLogger(string categoryName) => this;
        public void AddProvider(ILoggerProvider provider) => throw new NotSupportedException();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId id, TState state, Exception? error, Func<TState, Exception?, string> format)
        {
            var message = format(state, error);
            if (!message.Contains("databricks_zerobus_ingest_sdk", StringComparison.Ordinal)) return;
            Received.TrySetResult(message);
            Release.Task.Wait(TimeSpan.FromSeconds(20));
        }

        public void Dispose() => Release.TrySetResult();
    }
}
