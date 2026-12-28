using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamMetricsTests
{
    private static StreamLifetime Lifetime() => new(new object(), (IntPtr)1, _ => false,
        _ => { }, _ => Task.CompletedTask, _ => { }, false);

    private static StreamStats Stats(IntPtr _) => new(7, null, 0, null);

    [Test]
    public void Registry_AddRemoveAndPruneDeadLifetime()
    {
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Register(lifetime, "metrics.unit.live", "json", Stats);
        Assert.That(StreamMetricsRegistry.Observe().Any(m => m.Tags.ToArray().Any(t => Equals(t.Value, "metrics.unit.live"))), Is.True);
        StreamMetricsRegistry.Remove(entry);
        Assert.That(StreamMetricsRegistry.Observe().Any(m => m.Tags.ToArray().Any(t => Equals(t.Value, "metrics.unit.live"))), Is.False);

        var (dead, weakEntry) = RegisterAbandoned();
        GC.Collect(); GC.WaitForPendingFinalizers(); GC.Collect();
        Assert.That(dead.IsAlive, Is.False);
        _ = StreamMetricsRegistry.Observe().ToArray();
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
    public void Registry_ConcurrentAddAndRemoveKeepsLiveEntries()
    {
        const int count = 100;
        var prefix = $"metrics.unit.concurrent.{Guid.NewGuid():N}.";
        var lifetimes = Enumerable.Range(0, count).Select(_ => Lifetime()).ToArray();
        var entries = new StreamMetricsRegistry.Entry[count];
        Parallel.For(0, count, i => entries[i] = StreamMetricsRegistry.Register(lifetimes[i], prefix + i, "json", Stats));
        Parallel.For(0, count / 2, i => StreamMetricsRegistry.Remove(entries[i]));
        var measurements = StreamMetricsRegistry.Observe().Where(m => m.Tags.ToArray().Any(t =>
            t.Key == "zerobus.table" && t.Value is string table && table.StartsWith(prefix, StringComparison.Ordinal))).ToArray();
        Assert.That(measurements, Has.Length.EqualTo(count / 2));
        Parallel.For(count / 2, count, i => StreamMetricsRegistry.Remove(entries[i]));
        GC.KeepAlive(lifetimes);
    }

    [Test]
    public async Task Observe_SkipsBusyLifetimeWithoutWaiting()
    {
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Register(lifetime, "metrics.unit.busy", "proto", Stats);
        var field = typeof(StreamLifetime).GetField("_lifetimeLock", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var rw = (ReaderWriterLockSlim)field.GetValue(lifetime)!;
        using var held = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var holder = Task.Run(() =>
        {
            rw.EnterWriteLock();
            try { held.Set(); release.Wait(); }
            finally { rw.ExitWriteLock(); }
        });
        held.Wait();
        try
        {
            var observe = Task.Run(() => StreamMetricsRegistry.Observe().ToArray());
            Assert.That(await Task.WhenAny(observe, Task.Delay(2000)), Is.SameAs(observe));
            Assert.That((await observe).Any(m => m.Tags.ToArray().Any(t => Equals(t.Value, "metrics.unit.busy"))), Is.False);
        }
        finally { release.Set(); await holder; StreamMetricsRegistry.Remove(entry); }
    }

    [Test]
    public void Errors_MapsCodeAndStreamTags()
    {
        var lifetime = Lifetime();
        lifetime.RegisterMetrics("metrics.unit.errors", "arrow", Stats);
        var captured = new List<(long, Dictionary<string, object?>)>();
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ZerobusMetrics.MeterName && i.Name == "zerobus.client.errors") l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) => captured.Add((value, tags.ToArray().ToDictionary(t => t.Key, t => t.Value))));
        listener.Start();
        lifetime.RecordError(new ZerobusException("error", false, ZerobusErrorCode.InvalidState, null));
        Assert.That(captured, Has.Count.EqualTo(1));
        Assert.That(captured[0].Item1, Is.EqualTo(1));
        Assert.That(captured[0].Item2["zerobus.table"], Is.EqualTo("metrics.unit.errors"));
        Assert.That(captured[0].Item2["zerobus.stream.kind"], Is.EqualTo("arrow"));
        Assert.That(captured[0].Item2["error.type"], Is.EqualTo("InvalidState"));
        lifetime.RemoveMetrics();
    }
    [TestCase(false)]
    [TestCase(true)]
    public async Task AsyncFailure_CountsOnceAndCanceledWaitDoesNotCount(bool cancellable)
    {
        var lifetime = Lifetime();
        lifetime.RegisterMetrics("metrics.unit.async", "proto", Stats);
        var count = 0L;
        using var listener = new MeterListener();
        listener.InstrumentPublished = (i, l) => { if (i.Meter.Name == ZerobusMetrics.MeterName && i.Name == "zerobus.client.errors") l.EnableMeasurementEvents(i); };
        listener.SetMeasurementEventCallback<long>((_, value, tags, _) =>
        {
            foreach (var tag in tags) if (tag.Key == "zerobus.table" && Equals(tag.Value, "metrics.unit.async")) Interlocked.Add(ref count, value);
        });
        listener.Start();
        using var source = new CancellationTokenSource();
        var completion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var task = lifetime.RunCancelableAsync(_ => completion.Task, cancellable ? source.Token : default);
        completion.SetException(new ZerobusException("failure", false, ZerobusErrorCode.StreamClosed, null));
        Assert.ThrowsAsync<ZerobusException>(async () => await task);
        Assert.That(count, Is.EqualTo(1));

        var canceledCompletion = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var canceled = lifetime.RunCancelableAsync(_ => canceledCompletion.Task, source.Token);
        source.Cancel();
        Assert.ThrowsAsync<TaskCanceledException>(async () => await canceled);
        canceledCompletion.SetException(new ZerobusException("late", false, ZerobusErrorCode.StreamClosed, null));
        try { await canceledCompletion.Task; } catch (ZerobusException) { }
        Assert.That(count, Is.EqualTo(1));
        lifetime.RemoveMetrics();
    }

}
