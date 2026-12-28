using System.Collections.Concurrent;
using System.Diagnostics.Metrics;
using System.Runtime.Loader;

namespace Databricks.Zerobus;

// The registry holds only weak references to lifetimes. Collection prunes abandoned streams.
internal static class StreamMetricsRegistry
{
    private static readonly ConcurrentDictionary<Entry, byte> s_entries = new();
    private static readonly OnceInitializer s_instrumentsInit = new();
    private static Counter<long>? s_errors;

    // Creating an instrument publishes it to the listeners, and a listener can throw. Metrics are
    // optional, so a failure leaves that instrument off instead of failing the stream call. The
    // instruments are created once: a second attempt would publish a duplicate instrument. A stream
    // created from an InstrumentPublished callback during the create gets no instruments yet.
    private static void EnsureInstruments()
    {
        List<(string Name, Exception Error)>? failures = null;
        s_instrumentsInit.Ensure(() => failures = CreateInstruments());
        // Traced after the lock is released: a trace listener that takes an application lock must not
        // deadlock with another thread that waits here to create a stream.
        if (failures != null)
        {
            foreach (var (name, error) in failures)
                ZerobusMetrics.TraceInstrumentFailure(name, error);
        }
    }

    private static List<(string Name, Exception Error)> CreateInstruments()
    {
        var failures = new List<(string Name, Exception Error)>();
        try
        {
            s_errors = ZerobusMetrics.Meter.CreateCounter<long>(
                "zerobus.client.errors", "{error}", "Stream operation errors reported to the caller.");
        }
        catch (Exception ex) { failures.Add(("zerobus.client.errors", ex)); }
        // The framework's meter list holds the gauge callback, which points into this assembly.
        // Dispose the meter on unload, so a collectible load context can unload.
        var context = AssemblyLoadContext.GetLoadContext(typeof(StreamMetricsRegistry).Assembly);
        if (context is { IsCollectible: true })
            context.Unloading += static _ => ZerobusMetrics.Meter.Dispose();
        try
        {
            ZerobusMetrics.Meter.CreateObservableGauge(
                "zerobus.client.records.in_flight", Observe, "{record}",
                "Records accepted by ingest and not yet acknowledged.");
        }
        catch (Exception ex) { failures.Add(("zerobus.client.records.in_flight", ex)); }
        return failures;
    }

    internal static void RecordError(string table, string kind, ZerobusException error)
    {
        try
        {
            EnsureInstruments();
            s_errors?.Add(1, new("zerobus.table", table), new("zerobus.stream.kind", kind),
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

    internal static Entry Register(StreamLifetime lifetime, string table, string kind,
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy = null)
    {
        EnsureInstruments();
        var entry = new Entry(lifetime, table, kind, getStats, isBusy);
        s_entries.TryAdd(entry, 0);
        return entry;
    }

    internal static void Remove(Entry entry) => s_entries.TryRemove(entry, out _);

    // One point per table and stream kind: a callback must not return two points with the same
    // tags, because an aggregator keeps only one of them.
    internal static IEnumerable<Measurement<long>> Observe()
    {
        var sums = new Dictionary<(string Table, string Kind), long>();
        foreach (var (entry, _) in s_entries)
        {
            if (!entry.Lifetime.TryGetTarget(out var lifetime))
            {
                s_entries.TryRemove(entry, out _);
                continue;
            }
            try
            {
                if (lifetime.TryGetRecordsInFlight(entry.GetStats, entry.IsBusy, out var value))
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
