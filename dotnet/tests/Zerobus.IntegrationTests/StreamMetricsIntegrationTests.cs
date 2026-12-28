using System.Diagnostics.Metrics;
using Grpc.Core;
using NUnit.Framework;

namespace Databricks.Zerobus.IntegrationTests;

[TestFixture]
[Parallelizable(ParallelScope.Children)]
public class StreamMetricsIntegrationTests : IntegrationTestBase
{
    private const string Gauge = "zerobus.client.records.in_flight";
    private const string Errors = "zerobus.client.errors";

    [Test]
    public async Task Gauge_ReportsInFlightThenRemovesClosedStream()
    {
        var table = $"catalog.schema.metrics_{Guid.NewGuid():N}";
        await using var fixture = await MockServerFixture.StartAsync();
        fixture.MockServer.InjectResponses(table,
        [MockResponses.CreateStreamResponse("metrics"), MockResponses.RecordAckResponse(1, delayMs: 500)]);
        using var sdk = CreateDefaultSdk(fixture);
        using var stream = sdk.CreateJsonStream(new TableProperties(table), StreamAuth.Headers(new TestHeadersProvider()), CreateDefaultOptions());
        using var listener = new MetricListener(table, Gauge);
        for (var i = 0; i < 2; i++)
            stream.IngestRecord($"{{\"id\":{i}}}");
        listener.Collect();
        Assert.That(listener.Snapshot().Select(m => m.Value), Does.Contain(2));
        stream.Flush();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot().Select(m => m.Value), Does.Contain(0));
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
        for (var i = 0; i < 3; i++)
            stream.IngestRecord($"{{\"id\":{i}}}");
        var ex = Assert.Throws<ZerobusException>(() => stream.Flush())!;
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
