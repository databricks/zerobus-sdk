using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.Loader;

namespace Databricks.Zerobus;

// The registry holds only weak references to lifetimes. Collection prunes abandoned streams.
internal sealed class StreamMetricsRegistry
{
    /// <summary>The registry of the SDK meter. It shares the instrument lock with the Arrow counters.</summary>
    internal static readonly StreamMetricsRegistry Default = new(ZerobusMetrics.Meter, ZerobusMetrics.InstrumentLock);

    private readonly Meter _meter;
    private readonly ConcurrentDictionary<Entry, byte> _entries = new();
    private readonly OnceInitializer _instrumentsInit;
    private Counter<long>? _errors;

    internal StreamMetricsRegistry(Meter meter, object? initLock = null)
    {
        _meter = meter;
        _instrumentsInit = new(initLock);
    }

    // Creating an instrument publishes it to the listeners, and a listener can throw. Metrics are
    // optional, so a failure leaves that instrument off instead of failing the stream call. The
    // instruments are created once: a second attempt would publish a duplicate instrument. A stream
    // created from an InstrumentPublished callback during any instrument create of the meter (these
    // instruments or the Arrow counters) gets no instruments yet; a later register creates them.
    private void EnsureInstruments()
    {
        List<(string Name, Exception Error)>? failures = null;
        _instrumentsInit.Ensure(() => failures = CreateInstruments());
        // Traced after the lock is released: a trace listener that takes an application lock must not
        // deadlock with another thread that waits here to create a stream.
        if (failures != null)
        {
            foreach (var (name, error) in failures)
                ZerobusMetrics.TraceInstrumentFailure(name, error);
        }
    }

    private List<(string Name, Exception Error)> CreateInstruments()
    {
        var failures = new List<(string Name, Exception Error)>();
        try
        {
            Volatile.Write(ref _errors, _meter.CreateCounter<long>(
                "zerobus.client.errors", "{error}", "Stream operation errors reported to the caller."));
        }
        catch (Exception ex) { failures.Add(("zerobus.client.errors", ex)); }
        // The framework's meter list holds the gauge callbacks, which point into this assembly.
        // Dispose the meter on unload, so a collectible load context can unload.
        var context = AssemblyLoadContext.GetLoadContext(typeof(StreamMetricsRegistry).Assembly);
        if (context is { IsCollectible: true })
            context.Unloading += _ => _meter.Dispose();
        try
        {
            _meter.CreateObservableGauge(
                "zerobus.client.records.in_flight", ObserveRecordsInFlight, "{record}",
                "Records accepted by ingest and not yet acknowledged.");
        }
        catch (Exception ex) { failures.Add(("zerobus.client.records.in_flight", ex)); }
        try
        {
            _meter.CreateObservableGauge(
                "zerobus.client.stream.reconnects", ObserveReconnects, "{reconnect}",
                "Completed reconnects of the open streams. It goes down when a stream closes, fails or is recreated.");
        }
        catch (Exception ex) { failures.Add(("zerobus.client.stream.reconnects", ex)); }
        return failures;
    }

    // Runs only for a registered stream. The counter is null until a register creates it:
    // a stream registered from an InstrumentPublished callback can report an error before that.
    internal void RecordError(string table, string kind, ZerobusException error)
    {
        try
        {
            Volatile.Read(ref _errors)?.Add(1, new("zerobus.table", table), new("zerobus.stream.kind", kind),
                new("error.type", error.ErrorCode.ToString()));
        }
        catch { /* A listener must not replace the stream error. */ }
    }

    internal sealed class Entry(StreamLifetime lifetime, string table, string kind,
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy)
    {
        internal readonly WeakReference<StreamLifetime> Lifetime = new(lifetime);
        internal readonly (string Table, string Kind) Key = (table, kind);
        internal readonly Func<IntPtr, StreamStats> GetStats = getStats;
        internal readonly Func<bool>? IsBusy = isBusy;
    }

    internal Entry Register(StreamLifetime lifetime, string table, string kind,
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy = null)
    {
        EnsureInstruments();
        var entry = new Entry(lifetime, table, kind, getStats, isBusy);
        _entries.TryAdd(entry, 0);
        return entry;
    }

    internal void Remove(Entry entry) => _entries.TryRemove(entry, out _);

    internal IEnumerable<Measurement<long>> ObserveRecordsInFlight() => Observe(static stats => stats.RecordsInFlight);

    internal IEnumerable<Measurement<long>> ObserveReconnects() => Observe(static stats => stats.Reconnects);

    // One point per table and stream kind: a callback must not return two points with the same
    // tags, because an aggregator keeps only one of them.
    private List<Measurement<long>> Observe(Func<StreamStats, ulong> select)
    {
        var sums = new Dictionary<(string Table, string Kind), long>();
        foreach (var (entry, _) in _entries)
        {
            if (!entry.Lifetime.TryGetTarget(out var lifetime))
            {
                _entries.TryRemove(entry, out _);
                continue;
            }
            try
            {
                if (lifetime.TryGetStatsValue(entry.GetStats, entry.IsBusy, select, out var value))
                    sums[entry.Key] = checked(sums.GetValueOrDefault(entry.Key) + value);
            }
            catch { /* A failed stream must not stop collection of other streams. */ }
        }
        var result = new List<Measurement<long>>(sums.Count);
        foreach (var ((table, kind), sum) in sums)
            result.Add(new Measurement<long>(sum, new("zerobus.table", table), new("zerobus.stream.kind", kind)));
        return result;
    }
}
