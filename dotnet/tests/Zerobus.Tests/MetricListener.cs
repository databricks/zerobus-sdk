using System.Diagnostics.Metrics;

namespace Databricks.Zerobus.Tests;

/// <summary>Collects one SDK instrument's measurements for one table.</summary>
internal sealed class MetricListener : IDisposable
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
