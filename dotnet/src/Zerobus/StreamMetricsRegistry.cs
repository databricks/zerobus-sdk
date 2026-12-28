using System.Diagnostics.Metrics;

namespace Databricks.Zerobus;

// The registry holds only weak references to lifetimes. Collection prunes abandoned streams.
internal static class StreamMetricsRegistry
{
    private static Entry? s_head;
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

    internal sealed class Entry(StreamLifetime lifetime, string table, string kind, Func<IntPtr, StreamStats> getStats)
    {
        internal Entry? Next;
        internal int Removed;
        internal readonly WeakReference<StreamLifetime> Lifetime = new(lifetime);
        internal readonly Func<IntPtr, StreamStats> GetStats = getStats;
        internal readonly KeyValuePair<string, object?>[] Tags =
            [new("zerobus.table", table), new("zerobus.stream.kind", kind)];
    }

    internal static Entry Register(StreamLifetime lifetime, string table, string kind, Func<IntPtr, StreamStats> getStats)
    {
        var entry = new Entry(lifetime, table, kind, getStats);
        Entry? head;
        do
        {
            head = Volatile.Read(ref s_head);
            entry.Next = head;
        }
        while (Interlocked.CompareExchange(ref s_head, entry, head) != head);
        return entry;
    }

    internal static void Remove(Entry entry)
    {
        Volatile.Write(ref entry.Removed, 1);
        Prune();
    }

    // A failed compare-exchange means another traversal changed the list. Leave the entry
    // for a later pass rather than waiting. A removed predecessor may itself be unlinked.
    private static void Prune()
    {
        Entry? previous = null;
        var entry = Volatile.Read(ref s_head);
        while (entry is not null)
        {
            var next = Volatile.Read(ref entry.Next);
            if (Volatile.Read(ref entry.Removed) != 0 || !entry.Lifetime.TryGetTarget(out _))
            {
                var removed = previous is null
                    ? Interlocked.CompareExchange(ref s_head, next, entry) == entry
                    : Interlocked.CompareExchange(ref previous.Next, next, entry) == entry;
                if (!removed) previous = entry;
            }
            else previous = entry;
            entry = next;
        }
    }

    internal static IEnumerable<Measurement<long>> Observe()
    {
        Prune();
        var result = new List<Measurement<long>>();
        for (var entry = Volatile.Read(ref s_head); entry is not null; entry = Volatile.Read(ref entry.Next))
        {
            if (Volatile.Read(ref entry.Removed) != 0 || !entry.Lifetime.TryGetTarget(out var lifetime)) continue;
            try
            {
                if (lifetime.TryGetRecordsInFlight(entry.GetStats, out var value))
                    result.Add(new Measurement<long>(value, entry.Tags));
            }
            catch { /* A failed stream must not stop collection of other streams. */ }
        }
        return result;
    }
}
