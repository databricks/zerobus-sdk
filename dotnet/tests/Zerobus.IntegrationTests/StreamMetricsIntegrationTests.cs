using System.Diagnostics.Metrics;
using System.Reflection;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamMetricsIntegrationTests : IntegrationTestBase
{
    private const string Gauge = "zerobus.client.records.in_flight";
    private const string Errors = "zerobus.client.errors";

    [TestCase(false, true)]
    [TestCase(true, true)]
    [TestCase(false, false)]
    [TestCase(true, false)]
    public async Task Gauge_ReportsInFlightThenRemovesClosedStream(bool createAsync, bool json)
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        var ack = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics"), MockResponses.RecordAckResponse(1, release: ack.Task)]);
        using var sdk = CreateDefaultSdk(fixture);
        var auth = StreamAuth.Headers(new TestHeadersProvider());
        using TypedZerobusStream stream = (createAsync, json) switch
        {
            (false, true) => sdk.CreateJsonStream(new TableProperties(table), auth, CreateDefaultOptions()),
            (true, true) => await sdk.CreateJsonStreamAsync(new TableProperties(table), auth, CreateDefaultOptions()),
            (false, false) => sdk.CreateProtoStream(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()),
            (true, false) => await sdk.CreateProtoStreamAsync(new TableProperties(table, TestDescriptor.CreateTestDescriptorProto()), auth, CreateDefaultOptions()),
        };
        using var listener = new MetricListener(table, Gauge);
        // Release the ack before the stream is disposed, so a failed assert cannot hang the close.
        try
        {
            for (var i = 0; i < 2; i++)
            {
                if (stream is JsonZerobusStream jsonStream)
                    jsonStream.IngestRecord($"{{\"id\":{i}}}");
                else
                    ((ProtoZerobusStream)stream).IngestRecord(new[] { (byte)i });
            }
            listener.Collect();
            var inFlight = listener.Snapshot().Single();
            Assert.That(inFlight.Value, Is.EqualTo(2));
            Assert.That(inFlight.Tags["zerobus.stream.kind"], Is.EqualTo(json ? "json" : "proto"));
        }
        finally
        {
            ack.TrySetResult();
        }
        stream.Flush();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot().Single().Value, Is.Zero);
        stream.Close();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
    }

    [Test]
    public async Task FlushError_ReportsOnceWithKindAndCode()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics_error"), MockResponses.ErrorResponse(StatusCode.Internal, "failure")]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        using var listener = new MetricListener(table, Errors);
        var lifetime = (StreamLifetime)stream.InnerStream.GetType()
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream.InnerStream)!;
        var rw = (ReaderWriterLockSlim)typeof(StreamLifetime)
            .GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(lifetime)!;
        bool? lockHeld = null;
        // The listener runs after the stream released its lock, so it cannot deadlock a dispose.
        listener.OnMeasurement = () => lockHeld = rw.IsReadLockHeld || rw.IsWriteLockHeld;
        for (var i = 0; i < 3; i++)
            stream.IngestRecord($"{{\"id\":{i}}}");
        var ex = Assert.Throws<ZerobusException>(() => stream.Flush())!;
        Assert.That(lockHeld, Is.False);
        var errors = listener.Snapshot();
        Assert.That(errors, Has.Length.EqualTo(1));
        Assert.That(errors[0].Tags["zerobus.stream.kind"], Is.EqualTo("json"));
        Assert.That(errors[0].Tags["error.type"], Is.EqualTo(ex.ErrorCode.ToString()));
    }

    [Test]
    public async Task Gauge_RecreatedStreamKeepsTableAndKind()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("source"), MockResponses.CreateStreamResponse("replacement"), MockResponses.RecordAckResponse(2)]);
        using var sdk = CreateDefaultSdk(fixture);
        var source = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        source.Close();
        using var stream = sdk.RecreateStream(source);
        using var listener = new MetricListener(table, Gauge);
        for (var i = 0; i < 3; i++)
            stream.IngestRecord($"{{\"id\":{i}}}");
        stream.Flush();
        listener.Collect();
        var values = listener.Snapshot();
        Assert.That(values, Has.Length.EqualTo(1));
        Assert.That(values[0].Tags["zerobus.stream.kind"], Is.EqualTo("json"));
    }

    private sealed class MetricListener : IDisposable
    {
        private readonly object _lock = new();
        private readonly List<(long Value, Dictionary<string, object?> Tags)> _measurements = [];
        private readonly MeterListener _listener = new();
        // Disposing a MeterListener leaves its instruments enabled, so disable them explicitly.
        private readonly List<Instrument> _enabled = [];
        private bool _disposed;

        // Runs on the thread that reports each measurement, before it is stored.
        internal Action? OnMeasurement { get; set; }

        internal MetricListener(string table, string instrumentName)
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name != ZerobusMetrics.MeterName || instrument.Name != instrumentName)
                    return;
                lock (_lock)
                {
                    if (_disposed)
                        return;
                    _enabled.Add(instrument);
                    listener.EnableMeasurementEvents(instrument);
                }
            };
            _listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
            {
                var copy = tags.ToArray().ToDictionary(tag => tag.Key, tag => tag.Value);
                if (!Equals(copy.GetValueOrDefault("zerobus.table"), table))
                    return;
                OnMeasurement?.Invoke();
                lock (_lock)
                    _measurements.Add((value, copy));
            });
            _listener.Start();
        }

        internal void Collect() => _listener.RecordObservableInstruments();

        internal (long Value, Dictionary<string, object?> Tags)[] Snapshot()
        {
            lock (_lock)
                return _measurements.ToArray();
        }

        internal void Clear()
        {
            lock (_lock)
                _measurements.Clear();
        }

        public void Dispose()
        {
            lock (_lock)
            {
                _disposed = true;
                foreach (var instrument in _enabled)
                    _listener.DisableMeasurementEvents(instrument);
            }
            _listener.Dispose();
        }
    }
}
