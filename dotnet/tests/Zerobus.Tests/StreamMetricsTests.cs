using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.CompilerServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class StreamMetricsTests
{
    private const string Gauge = "zerobus.client.records.in_flight";
    private const string ReconnectsGauge = "zerobus.client.stream.reconnects";
    private const string Errors = "zerobus.client.errors";

    private static StreamLifetime Lifetime(Action<IntPtr>? close = null, Func<IntPtr, Task>? closeAsync = null,
        bool throwDisposeFailure = false) =>
        new(new object(), (IntPtr)1, _ => false, close ?? (_ => { }), closeAsync ?? (_ => Task.CompletedTask),
            _ => { }, throwDisposeFailure);

    private static ZerobusException Error(ZerobusErrorCode code = ZerobusErrorCode.StreamClosed) =>
        new("failure", false, code, null);

    private static T Field<T>(StreamLifetime lifetime, string name) =>
        (T)typeof(StreamLifetime).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(lifetime)!;

    private static StreamStats Stats(IntPtr _) => new(7, null, 3, null);

    [TestCase(RecordType.Json, "json")]
    [TestCase(RecordType.Proto, "proto")]
    [TestCase(RecordType.Avro, "avro")]
    public async Task GrpcStream_RegistersKindTag(RecordType recordType, string kind)
    {
        var table = $"metrics.unit.kind_{kind}";
        using var listener = new MetricListener(table, Errors);
#pragma warning disable ZEROBUS0001 // The typed streams wrap the legacy stream.
        var stream = new ZerobusStream(IntPtr.Zero, null);
        var lifetime = (StreamLifetime)typeof(ZerobusStream)
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
#pragma warning restore ZEROBUS0001
        stream.RegisterMetrics(table, recordType);
        lifetime.RecordError(Error());
        var error = listener.Snapshot().Single();
        Assert.That(error.Tags["zerobus.stream.kind"], Is.EqualTo(kind));
        await stream.DisposeAsync();
    }

    [Test]
    public void Registry_AddRemoveAndPruneDeadLifetime()
    {
        const string table = "metrics.unit.live";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Default.Register(lifetime, table, "json", Stats);
        listener.Collect();
        Assert.That(listener.Snapshot(), Has.Length.EqualTo(1));
        StreamMetricsRegistry.Default.Remove(entry);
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
        var entry = StreamMetricsRegistry.Default.Register(lifetime, "metrics.unit.dead", "proto", Stats);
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
            entries[i] = StreamMetricsRegistry.Default.Register(lifetimes[i], table, "json", Stats);
        });
        Parallel.For(0, count / 2, i =>
        {
            StreamMetricsRegistry.Default.Remove(entries[i]);
        });
        listener.Collect();
        var point = listener.Snapshot().Single();
        Assert.That(point.Value, Is.EqualTo(count / 2 * 7));
        Parallel.For(count / 2, count, i =>
        {
            StreamMetricsRegistry.Default.Remove(entries[i]);
        });
        GC.KeepAlive(lifetimes);
    }

    [Test]
    public void Observe_SumsStreamsPerTableAndKind()
    {
        const string table = "metrics.unit.sum";
        using var listener = new MetricListener(table, Gauge);
        var lifetimes = new[] { Lifetime(), Lifetime(), Lifetime() };
        var entries = new[]
        {
            StreamMetricsRegistry.Default.Register(lifetimes[0], table, "json", Stats),
            StreamMetricsRegistry.Default.Register(lifetimes[1], table, "json", Stats),
            StreamMetricsRegistry.Default.Register(lifetimes[2], table, "proto", Stats),
        };
        try
        {
            listener.Collect();
            var points = listener.Snapshot().ToDictionary(m => (string)m.Tags["zerobus.stream.kind"]!, m => m.Value);
            Assert.That(points, Is.EqualTo(new Dictionary<string, long> { ["json"] = 14, ["proto"] = 7 }));
        }
        finally
        {
            foreach (var entry in entries)
                StreamMetricsRegistry.Default.Remove(entry);
        }
        GC.KeepAlive(lifetimes);
    }

    [Test]
    public void ReconnectsGauge_SumsReconnectsPerTableAndKind()
    {
        const string table = "metrics.unit.reconnects";
        using var listener = new MetricListener(table, ReconnectsGauge);
        var lifetimes = new[] { Lifetime(), Lifetime(), Lifetime() };
        var entries = new[]
        {
            StreamMetricsRegistry.Default.Register(lifetimes[0], table, "json", Stats),
            StreamMetricsRegistry.Default.Register(lifetimes[1], table, "json", Stats),
            StreamMetricsRegistry.Default.Register(lifetimes[2], table, "arrow", Stats),
        };
        try
        {
            listener.Collect();
            var points = listener.Snapshot().ToDictionary(m => (string)m.Tags["zerobus.stream.kind"]!, m => m.Value);
            Assert.That(points, Is.EqualTo(new Dictionary<string, long> { ["json"] = 6, ["arrow"] = 3 }));
        }
        finally
        {
            foreach (var entry in entries)
                StreamMetricsRegistry.Default.Remove(entry);
        }
        GC.KeepAlive(lifetimes);
    }

    [Test]
    public void Observe_FailingStreamDoesNotHideOthers()
    {
        const string table = "metrics.unit.isolation";
        using var listener = new MetricListener(table, Gauge);
        var failing = Lifetime();
        var healthy = Lifetime();
        var entries = new[]
        {
            StreamMetricsRegistry.Default.Register(failing, table, "json", _ => throw Error()),
            StreamMetricsRegistry.Default.Register(healthy, table, "json", Stats),
        };
        try
        {
            listener.Collect();
            Assert.That(listener.Snapshot().Single().Value, Is.EqualTo(7));
        }
        finally
        {
            foreach (var entry in entries)
                StreamMetricsRegistry.Default.Remove(entry);
        }
        GC.KeepAlive(failing);
        GC.KeepAlive(healthy);
    }

    [Test]
    public void Gauge_CloseFailedBeforeNativeCloseKeepsReportingUntilClosed()
    {
        const string table = "metrics.unit.close_retry";
        using var listener = new MetricListener(table, Gauge);
        var fail = true;
        var lifetime = Lifetime(close: _ =>
        {
            if (fail) throw Error(ZerobusErrorCode.ConnectionTimeout);
        });
        lifetime.RegisterMetrics(table, "json", Stats);
        Assert.Throws<ZerobusException>(lifetime.Close);
        listener.Collect();
        Assert.That(listener.Snapshot().Single().Value, Is.EqualTo(7));

        fail = false;
        lifetime.Close();
        listener.Clear();
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
        Assert.That(Field<StreamMetricsRegistry.Entry?>(lifetime, "_metrics"), Is.Null);
    }

    [Test]
    public async Task Gauge_SkipsRunningClose()
    {
        const string table = "metrics.unit.closing";
        using var listener = new MetricListener(table, Gauge);
        var close = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = Lifetime(closeAsync: _ => close.Task);
        lifetime.RegisterMetrics(table, "json", Stats);
        var closing = lifetime.CloseAsync(default);
        listener.Collect();
        Assert.That(listener.Snapshot(), Is.Empty);
        close.SetResult();
        await closing;
        Assert.That(Field<StreamMetricsRegistry.Entry?>(lifetime, "_metrics"), Is.Null);
    }

    [Test]
    public async Task Observe_SkipsBusyLifetimeWithoutWaiting()
    {
        const string table = "metrics.unit.busy";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var entry = StreamMetricsRegistry.Default.Register(lifetime, table, "proto", Stats);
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
            StreamMetricsRegistry.Default.Remove(entry);
        }
    }

    [Test]
    public void Observe_SkipsBusyRegistration()
    {
        const string table = "metrics.unit.claimed";
        using var listener = new MetricListener(table, Gauge);
        var lifetime = Lifetime();
        var busy = true;
        var entry = StreamMetricsRegistry.Default.Register(lifetime, table, "json", Stats, () => busy);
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
            StreamMetricsRegistry.Default.Remove(entry);
        }
        GC.KeepAlive(lifetime);
    }

    [Test]
    public void Registry_SharesTheInstrumentLockWithArrowCounters()
    {
        // One lock, so a create whose callback starts the other create cannot deadlock with a thread
        // that starts them in the opposite order.
        static object Lock(OnceInitializer init) =>
            typeof(OnceInitializer).GetField("_lock", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(init)!;
        static T Private<T>(Type type, object? target, string name) =>
            (T)type.GetField(name, BindingFlags.Instance | BindingFlags.Static | BindingFlags.NonPublic)!.GetValue(target)!;
        var registry = Private<OnceInitializer>(typeof(StreamMetricsRegistry), StreamMetricsRegistry.Default, "_instrumentsInit");
        var counters = Private<LazyArrowCounters>(typeof(NativeStreamStatBridge), null, "s_counters");
        var arrow = Private<OnceInitializer>(typeof(LazyArrowCounters), counters, "_init");
        Assert.That(Lock(registry), Is.SameAs(ZerobusMetrics.InstrumentLock));
        Assert.That(Lock(arrow), Is.SameAs(ZerobusMetrics.InstrumentLock));
    }

    [Test]
    public void Registry_InstrumentPublishedThatRegistersAStream_DoesNotRecurse()
    {
        const string table = "metrics.unit.nested";
        using var meter = new Meter($"Databricks.Zerobus.Tests.{Guid.NewGuid():N}");
        var registry = new StreamMetricsRegistry(meter);
        var lifetime = Lifetime();
        var published = 0;
        var errors = 0L;
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter != meter)
                    return;
                published++;
                meterListener.EnableMeasurementEvents(instrument);
                // As a stream create from the callback registers on the same thread.
                registry.Register(lifetime, table, "json", Stats);
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) =>
        {
            if (instrument.Name == Errors) errors += value;
        });
        listener.Start();

        registry.Register(lifetime, table, "json", Stats);
        Assert.That(published, Is.EqualTo(3));
        registry.Register(lifetime, table, "json", Stats);
        Assert.That(published, Is.EqualTo(3));
        registry.RecordError(table, "json", Error());
        Assert.That(errors, Is.EqualTo(1));
    }

    [Test]
    public void Registry_ThrowingInstrumentPublished_LeavesInstrumentsOffAndTracesAfterLock()
    {
        const string table = "metrics.unit.throwing";
        using var meter = new Meter($"Databricks.Zerobus.Tests.{Guid.NewGuid():N}");
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter == meter)
                    throw new InvalidOperationException("listener failed");
            },
        };
        listener.Start();
        var initLock = new object();
        var registry = new StreamMetricsRegistry(meter, initLock);
        // The first trace listener records whether the create still holds the lock. The second
        // throws, which must not fail the register.
        var lockHeld = new List<bool>();
        var traced = new NativeStreamStatBridgeTests.RecordingTraceListener(
            onLine: () => lockHeld.Add(Monitor.IsEntered(initLock)));
        var throwing = new NativeStreamStatBridgeTests.RecordingTraceListener(throws: true);
        Trace.Listeners.Add(traced);
        Trace.Listeners.Add(throwing);
        try
        {
            Assert.DoesNotThrow(() => registry.Register(Lifetime(), table, "json", Stats));
        }
        finally
        {
            Trace.Listeners.Remove(traced);
            Trace.Listeners.Remove(throwing);
        }
        var failures = traced.Lines.Where(line => line.Contains("listener failed")).ToArray();
        Assert.That(failures, Has.Length.EqualTo(3));
        Assert.That(failures[0], Does.Contain(Errors));
        Assert.That(failures[1], Does.Contain(Gauge));
        Assert.That(failures[2], Does.Contain(ReconnectsGauge));
        Assert.That(lockHeld, Is.Not.Empty.And.All.False);
        // The errors counter is off, so an error counts nothing and does not throw.
        Assert.DoesNotThrow(() => registry.RecordError(table, "json", Error()));
    }

    [TestCase(true, TestName = "NestedCrossCreate_FromArrowCreate_GetsNoInstrumentsAndTracesAfterLock")]
    [TestCase(false, TestName = "NestedCrossCreate_FromRegistryCreate_GetsNoInstrumentsAndTracesAfterLock")]
    public void NestedCrossCreate_GetsNoInstrumentsAndTracesAfterLock(bool arrowFirst)
    {
        const string table = "metrics.unit.cross";
        using var meter = new Meter($"Databricks.Zerobus.Tests.{Guid.NewGuid():N}");
        var initLock = new object();
        var registry = new StreamMetricsRegistry(meter, initLock);
        var arrow = new LazyArrowCounters(meter, initLock);
        var lifetime = Lifetime();
        var published = new List<string>();
        var nestedArrow = new List<ArrowCounters>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, _) =>
            {
                if (instrument.Meter != meter)
                    return;
                published.Add(instrument.Name);
                // As a callback that creates a stream of the other kind: an Arrow stream from a
                // registry instrument, a JSON stream from an Arrow counter.
                if (instrument.Name is Errors or Gauge or ReconnectsGauge)
                    nestedArrow.Add(arrow.Get());
                else
                    registry.Register(lifetime, table, "json", Stats);
                // Each failure is traced, so the trace listener sees whether the lock is still held.
                throw new InvalidOperationException("cross listener failed");
            },
        };
        listener.Start();
        var lockHeld = new List<bool>();
        var traced = new NativeStreamStatBridgeTests.RecordingTraceListener(
            onLine: () => lockHeld.Add(Monitor.IsEntered(initLock)));
        Trace.Listeners.Add(traced);
        try
        {
            if (arrowFirst)
            {
                var counters = arrow.Get();
                Assert.That(counters, Is.Not.SameAs(ArrowCounters.None));
                // The nested register made no registry instruments.
                Assert.That(published, Has.Count.EqualTo(5).And.None.EqualTo(Errors).And.None.EqualTo(Gauge));
                registry.Register(lifetime, table, "json", Stats);
                Assert.That(published.Skip(5), Is.EqualTo(new[] { Errors, Gauge, ReconnectsGauge }));
                Assert.That(nestedArrow, Has.Count.EqualTo(3).And.All.SameAs(counters));
            }
            else
            {
                registry.Register(lifetime, table, "json", Stats);
                Assert.That(published, Is.EqualTo(new[] { Errors, Gauge, ReconnectsGauge }));
                Assert.That(nestedArrow, Has.Count.EqualTo(3).And.All.SameAs(ArrowCounters.None));
                var counters = arrow.Get();
                Assert.That(counters, Is.Not.SameAs(ArrowCounters.None));
                Assert.That(published, Has.Count.EqualTo(8));
            }
        }
        finally
        {
            Trace.Listeners.Remove(traced);
        }
        Assert.That(traced.Lines.Count(line => line.Contains("cross listener failed")), Is.EqualTo(8));
        Assert.That(lockHeld, Is.Not.Empty.And.All.False);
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
        // Dispose waits for the late failure's async operation to end, so its count is final.
        await lifetime.DisposeAsync().AsTask().WaitAsync(TimeSpan.FromSeconds(10));
        Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(1));
    }

    // A stream that logs the dispose failure (gRPC) counts it as one that throws it (Arrow).
    [Test]
    public void Dispose_CloseErrorCountsOnce([Values] bool async, [Values] bool throwDisposeFailure)
    {
        const string table = "metrics.unit.dispose_close";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime(close: _ => throw Error(ZerobusErrorCode.ConnectionTimeout),
            closeAsync: _ => Task.FromException(Error(ZerobusErrorCode.ConnectionTimeout)), throwDisposeFailure);
        lifetime.RegisterMetrics(table, "json", Stats);
        if (!throwDisposeFailure)
        {
            if (async) lifetime.DisposeAsync().AsTask().GetAwaiter().GetResult();
            else lifetime.Dispose(disposing: true);
        }
        else if (async)
            Assert.ThrowsAsync<ZerobusException>(async () => await lifetime.DisposeAsync());
        else
            Assert.Throws<ZerobusException>(() => lifetime.Dispose(disposing: true));
        var error = listener.Snapshot().Single();
        Assert.That(error.Value, Is.EqualTo(1));
        Assert.That(error.Tags["error.type"], Is.EqualTo("ConnectionTimeout"));
    }

    [Test]
    public void CloseAsync_FailureCountsOnce()
    {
        const string table = "metrics.unit.close_async";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime(closeAsync: _ => Task.FromException(Error()));
        lifetime.RegisterMetrics(table, "json", Stats);
        Assert.ThrowsAsync<ZerobusException>(() => lifetime.CloseAsync(default));
        Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(1));
    }

    [Test]
    public async Task ClaimedLifetime_CountsOnceWithoutNativeCall()
    {
        const string table = "metrics.unit.claimed_error";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime();
        lifetime.RegisterMetrics(table, "arrow", Stats);
        lifetime.ClaimRecreate();
        var called = false;
        var ex = Assert.ThrowsAsync<ZerobusException>(() => lifetime.RunCancelableAsync(_ =>
        {
            called = true;
            return Task.FromResult(0L);
        }, default));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        Assert.That(called, Is.False);
        var error = listener.Snapshot().Single();
        Assert.That(error.Value, Is.EqualTo(1));
        Assert.That(error.Tags["error.type"], Is.EqualTo("InvalidState"));
        lifetime.ReleaseRecreate();
        await lifetime.DisposeAsync();
    }

    [Test]
    public async Task IngestRejectedDuringClose_CountsInvalidStateOnce()
    {
        const string table = "metrics.unit.rejected_ingest";
        using var listener = new MetricListener(table, Errors);
        var close = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = Lifetime(closeAsync: _ => close.Task);
        lifetime.RegisterMetrics(table, "json", Stats);
        var closing = lifetime.CloseAsync(default);
        var call = lifetime.RunCancelableAsync(_ => Task.FromResult(1L), default, rejectDuringClose: true);
        var ex = Assert.ThrowsAsync<ZerobusException>(() => call);
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        close.SetResult();
        await closing;
        await lifetime.DisposeAsync();
        var error = listener.Snapshot().Single();
        Assert.That(error.Value, Is.EqualTo(1));
        Assert.That(error.Tags["error.type"], Is.EqualTo("InvalidState"));
    }

    [Test]
    public async Task CallAfterPendingClose_FailureCountsOnce()
    {
        const string table = "metrics.unit.after_close";
        using var listener = new MetricListener(table, Errors);
        var close = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lifetime = Lifetime(closeAsync: _ => close.Task);
        lifetime.RegisterMetrics(table, "json", Stats);
        var closing = lifetime.CloseAsync(default);
        var call = lifetime.RunCancelableAsync(_ => Task.FromException<long>(Error()), default);
        Assert.That(call.IsCompleted, Is.False);
        close.SetResult();
        await closing;
        Assert.ThrowsAsync<ZerobusException>(() => call);
        await lifetime.DisposeAsync();
        Assert.That(listener.Snapshot().Sum(m => m.Value), Is.EqualTo(1));
    }

    [Test]
    public async Task Errors_ListenerRunsAfterLockAndDrain()
    {
        const string table = "metrics.unit.listener_locks";
        using var listener = new MetricListener(table, Errors);
        var lifetime = Lifetime();
        lifetime.RegisterMetrics(table, "json", Stats);
        var rw = Field<ReaderWriterLockSlim>(lifetime, "_lifetimeLock");
        var drained = Field<ManualResetEventSlim>(lifetime, "_asyncOperationsDrained");
        var states = new List<(bool LockHeld, bool Drained)>();
        listener.OnMeasurement = () => states.Add((rw.IsReadLockHeld || rw.IsWriteLockHeld, drained.IsSet));

        // A call that throws at once is counted after the read lock is released.
        Assert.ThrowsAsync<ZerobusException>(() => lifetime.RunCancelableAsync<long>(_ => throw Error(), default));
        // A failed native task is counted after its async operation ended, which a dispose waits for.
        var completion = new TaskCompletionSource<long>();
        var task = lifetime.RunCancelableAsync(_ => completion.Task, default);
        completion.SetException(Error());
        Assert.ThrowsAsync<ZerobusException>(() => task);
        // A native task that has already failed is counted after the read lock is released too,
        // with and without a cancelable wait.
        Assert.ThrowsAsync<ZerobusException>(() => lifetime.RunCancelableAsync(_ => Task.FromException<long>(Error()), default));
        using var cts = new CancellationTokenSource();
        Assert.ThrowsAsync<ZerobusException>(() => lifetime.RunCancelableAsync(_ => Task.FromException<long>(Error()), cts.Token));
        Assert.ThrowsAsync<ZerobusException>(() => lifetime.RunCancelableAsync(_ => Task.FromException(Error()), cts.Token));

        Assert.That(states, Is.EqualTo(Enumerable.Repeat((false, true), 5)));
        await lifetime.DisposeAsync();
    }

    [TestCase("IngestBatch")]
    [TestCase("IngestIpcBatch")]
    [TestCase("WaitForOffset")]
    [TestCase("Flush")]
    [TestCase("Close")]
    public void ArrowStream_SyncCallFailureCountsOnce(string call)
    {
        var table = $"metrics.unit.arrow_sync_{call}";
        using var listener = new MetricListener(table, Errors);
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        stream.RegisterMetrics(table);
        var lifetime = (StreamLifetime)typeof(ZerobusArrowStream)
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
        // A claimed stream fails each call before the native call.
        lifetime.ClaimRecreate();
        using var batch = ArrowBatchTests.TestBatch();
        var ex = Assert.Throws<ZerobusException>(() =>
        {
            switch (call)
            {
                case "IngestBatch": stream.IngestBatch(batch); break;
                case "IngestIpcBatch": stream.IngestIpcBatch(new byte[] { 1 }); break;
                case "WaitForOffset": stream.WaitForOffset(0); break;
                case "Flush": stream.Flush(); break;
                default: stream.Close(); break;
            }
        })!;
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
        var error = listener.Snapshot().Single();
        Assert.That(error.Value, Is.EqualTo(1));
        Assert.That(error.Tags["error.type"], Is.EqualTo("InvalidState"));
        lifetime.ReleaseRecreate();
        stream.Dispose();
    }

    [Test]
    public void ArrowStream_RegistersArrowKindUntilDisposed()
    {
        const string table = "metrics.unit.arrow_registration";
        using var listener = new MetricListener(table, Errors);
        var stream = new ZerobusArrowStream(IntPtr.Zero);
        var lifetime = (StreamLifetime)typeof(ZerobusArrowStream)
            .GetField("_lifetime", BindingFlags.Instance | BindingFlags.NonPublic)!.GetValue(stream)!;
        Assert.That(stream.MetricsTable, Is.Null);
        stream.RegisterMetrics(table);
        Assert.That(stream.MetricsTable, Is.EqualTo(table));
        Assert.That(Field<StreamMetricsRegistry.Entry?>(lifetime, "_metrics")?.Key, Is.EqualTo((table, "arrow")));
        lifetime.RecordError(Error());
        Assert.That(listener.Snapshot().Single().Tags["zerobus.stream.kind"], Is.EqualTo("arrow"));
        stream.Dispose();
        Assert.That(Field<StreamMetricsRegistry.Entry?>(lifetime, "_metrics"), Is.Null);
    }
}
