using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamMetricsTests
{
    private const string Gauge = "zerobus.client.records.in_flight";
    private const string Errors = "zerobus.client.errors";

    private static StreamLifetime Lifetime() => new(new object(), (IntPtr)1, _ => false,
        _ => { }, _ => Task.CompletedTask, _ => { }, false);

    private static StreamStats Stats(IntPtr _) => new(7, null, 0, null);

    [Test]
    public void Registry_AddRemoveAndPruneDeadLifetime()
    {
        const string table = "metrics.unit.live";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Register(lifetime, table, "json", Stats);
        listener.Collect();
        Assert.That(listener.Snapshot(), Has.Length.EqualTo(1));
        StreamMetricsRegistry.Remove(entry);
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);

        var (dead, weakEntry) = RegisterAbandoned();
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(dead.IsAlive, Is.False);
        listener.Collect();
        GC.Collect();
        Assert.That(weakEntry.IsAlive, Is.False);
        GC.KeepAlive(lifetime);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (WeakReference, WeakReference) RegisterAbandoned()
    {
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Register(lifetime, "metrics.unit.dead", "proto", Stats);
        return (new WeakReference(lifetime), new WeakReference(entry));
    }

    [Test]
    public void Registry_DoesNotKeepRegisteredStreamAlive()
    {
        const string table = "metrics.unit.abandoned_stream";
        using var listener = new MetricListener(table, Gauge);
        var stream = RegisterAbandonedStream(table);
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        listener.Collect();
        Assert.That(stream.IsAlive, Is.False);
        Assert.That(listener.Snapshot(), Is.Empty);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static WeakReference RegisterAbandonedStream(string table)
    {
#pragma warning disable ZEROBUS0001 // Exercise legacy stream registration.
        var stream = new ZerobusStream(IntPtr.Zero, null);
#pragma warning restore ZEROBUS0001
        stream.RegisterMetrics(table, RecordType.Json);
        return new WeakReference(stream);
    }

    [Test]
    public void Registry_ConcurrentAddAndRemoveKeepsLiveEntries()
    {
        const int count = 100;
        var table = $"metrics.unit.concurrent.{Guid.NewGuid():N}";
        using var listener = new MetricListener(table, Gauge);
        var lifetimes = Enumerable.Range(0, count).Select(_ => Lifetime()).ToArray();
        var entries = new StreamMetricsRegistry.Entry[count];
        Parallel.For(0, count, i =>
        {
            entries[i] = StreamMetricsRegistry.Register(lifetimes[i], table, "json", Stats);
        });
        Parallel.For(0, count / 2, i =>
        {
            StreamMetricsRegistry.Remove(entries[i]);
        });
        listener.Collect();
        Assert.That(listener.Snapshot(), Has.Length.EqualTo(count / 2));
        Parallel.For(count / 2, count, i =>
        {
            StreamMetricsRegistry.Remove(entries[i]);
        });
        GC.KeepAlive(lifetimes);
    }

    [Test]
    public async Task Observe_SkipsBusyLifetimeWithoutWaiting()
    {
        const string table = "metrics.unit.busy";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Register(lifetime, table, "proto", Stats);
        var field = typeof(StreamLifetime).GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var rw = (ReaderWriterLockSlim)field.GetValue(lifetime)!;
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = Task.Run(() =>
        {
            rw.EnterWriteLock();
            try
            {
                held.Set();
                release.Wait();
            }
            finally
            {
                rw.ExitWriteLock();
            }
        });
        held.Wait();
        try
        {
            var observe = Task.Run(listener.Collect);
            Assert.That(await Task.WhenAny(observe, Task.Delay(2000)), Is.SameAs(observe));
            await observe;
            Assert.That(listener.Snapshot(), Is.Empty);
        }
        finally
        {
            release.Set();
            await holder;
            StreamMetricsRegistry.Remove(entry);
        }
    }

    [Test]
    public void Observe_SkipsBusyRegistration()
    {
        const string table = "metrics.unit.claimed";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var busy = true;
        var entry = StreamMetricsRegistry.Register(lifetime, table, "json", Stats, () => busy);
        try
        {
            listener.Collect();
            Assert.That(listener.Snapshot(), Is.Empty);
            busy = false;
            listener.Collect();
            Assert.That(listener.Snapshot().Single().Value, Is.EqualTo(7));
        }
        finally
        {
            StreamMetricsRegistry.Remove(entry);
        }
        GC.KeepAlive(lifetime);
    }

    [Test]
    public void Errors_MapsCodeAndStreamTags()
    {
        const string table = "metrics.unit.errors";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime();
        lifetime.RegisterMetrics(table, "arrow", Stats);
        lifetime.RecordError(new ZerobusException("error", false, ZerobusErrorCode.InvalidState, null));
        var captured = listener.Snapshot();
        Assert.That(captured, Has.Length.EqualTo(1));
        Assert.That(captured[0].Value, Is.EqualTo(1));
        Assert.That(captured[0].Tags["zerobus.table"], Is.EqualTo(table));
        Assert.That(captured[0].Tags["zerobus.stream.kind"], Is.EqualTo("arrow"));
        Assert.That(captured[0].Tags["error.type"], Is.EqualTo("InvalidState"));
        lifetime.RemoveMetrics();
    }

    [TestCase(false)]
    [TestCase(true)]
    public async Task AsyncFailure_CountsOnceAndCanceledWaitDoesNotCount(bool cancellable)
    {
        const string table = "metrics.unit.async";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime();
        lifetime.RegisterMetrics(table, "proto", Stats);
        using var source = new CancellationTokenSource();
        var completion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var task = lifetime.RunCancelableAsync(_ => completion.Task, cancellable ? source.Token : default);
        completion.SetException(new ZerobusException("failure", false, ZerobusErrorCode.StreamClosed, null));
        Assert.ThrowsAsync<ZerobusException>(async () => await task);
        Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(1));

        var canceledCompletion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = lifetime.RunCancelableAsync(_ => canceledCompletion.Task, source.Token);
        source.Cancel();
        Assert.ThrowsAsync<TaskCanceledException>(async () => await canceled);
        canceledCompletion.SetException(new ZerobusException("late", false, ZerobusErrorCode.StreamClosed, null));
        try
        {
            await canceledCompletion.Task;
        }
        catch (ZerobusException)
        {
        }
        Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(1));
        lifetime.RemoveMetrics();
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
