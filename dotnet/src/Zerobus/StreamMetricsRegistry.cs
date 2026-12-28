using System.Collections.Concurrent;
using System.Diagnostics.Metrics;

namespace Databricks.Zerobus;

// The registry holds only weak references to lifetimes. Collection prunes abandoned streams.
internal static class StreamMetricsRegistry
{
    private static readonly ConcurrentDictionary<Entry, byte> s_entries = new();
    private static readonly ObservableGauge<long> InFlight = ZerobusMetrics.Meter.CreateObservableGauge(
        "zerobus.client.records.in_flight", Observe, "{record}",
        "Records accepted by ingest and not yet acknowledged.");

    private static readonly Counter<long> Errors = ZerobusMetrics.Meter.CreateCounter<long>(
        "zerobus.client.errors", "{error}", "Stream operation errors reported to the caller.");

    internal static void RecordError(string table, string kind, ZerobusException error)
    {
        try
        {
            Errors.Add(1, new("zerobus.table", table), new("zerobus.stream.kind", kind),
                new("error.type", error.ErrorCode.ToString()));
        }
        catch { /* A listener must not replace the stream error. */ }
    }

    internal sealed class Entry(StreamLifetime lifetime, string table, string kind,
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy)
    {
        internal readonly WeakReference<StreamLifetime> Lifetime = new(lifetime);
        internal readonly Func<IntPtr, StreamStats> GetStats = getStats;
        internal readonly Func<bool>? IsBusy = isBusy;
        internal readonly KeyValuePair<string, object?>[] Tags =
            [new("zerobus.table", table), new("zerobus.stream.kind", kind)];
    }

    internal static Entry Register(StreamLifetime lifetime, string table, string kind,
        Func<IntPtr, StreamStats> getStats, Func<bool>? isBusy = null)
    {
        var entry = new Entry(lifetime, table, kind, getStats, isBusy);
        s_entries.TryAdd(entry, 0);
        return entry;
    }

    internal static void Remove(Entry entry) => s_entries.TryRemove(entry, out _);

    internal static IEnumerable<Measurement<long>> Observe()
    {
        var result = new List<Measurement<long>>();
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
                    result.Add(new Measurement<long>(value, entry.Tags));
            }
            catch { /* A failed stream must not stop collection of other streams. */ }
        }
        return result;
    }
}
