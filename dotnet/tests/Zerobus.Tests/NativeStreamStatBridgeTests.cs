using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

// Drives the stats trampoline with built events. The .NET tests have no Arrow Flight mock that
// acknowledges data, so counters after a real ingest are not covered here.
[TestFixture]
[NonParallelizable]
public unsafe class NativeStreamStatBridgeTests
{
    private const string Table = "catalog.schema.table";
    private const string TableTag = "zerobus.table=catalog.schema.table";
    private const string Sent = "zerobus.client.records.sent";
    private const string Bytes = "zerobus.client.bytes.sent";
    private const string Uncompressed = "zerobus.client.bytes.uncompressed";
    private const string Acked = "zerobus.client.batches.acked";
    private const string Reconnects = "zerobus.client.reconnects";

    private const BindingFlags Flags = BindingFlags.Instance | BindingFlags.NonPublic;

    [Test]
    public void BatchSent_AddsRecordsAndBytesWithTableTag()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            Deliver(recorder, BatchSent(records: 5, approximateBytes: 100, uncompressedBytes: 300));
            Assert.That(listener.Snapshot(), Is.EqualTo(new[]
            {
                $"{Sent} 5 {TableTag}",
                $"{Bytes} 100 {TableTag}",
                $"{Uncompressed} 300 {TableTag}",
            }));
        });
    }

    [Test]
    public void BatchAcked_CountsOneBatchPerEvent()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            Deliver(recorder, Event(FfiStreamStatKind.BatchAcked));
            Deliver(recorder, Event(FfiStreamStatKind.BatchAcked));
            Assert.That(listener.Snapshot(), Is.EqualTo(new[]
            {
                $"{Acked} 1 {TableTag}",
                $"{Acked} 1 {TableTag}",
            }));
        });
    }

    [Test]
    public void Reconnected_TagsReasonAndCountsUnknownReasons()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            Deliver(recorder, Event(FfiStreamStatKind.Reconnected, reason: FfiReconnectReason.TransientFailure));
            Deliver(recorder, Event(FfiStreamStatKind.Reconnected, reason: FfiReconnectReason.ServerRotation));
            // NONE and values this SDK does not know still count, as reason "unknown".
            Deliver(recorder, Event(FfiStreamStatKind.Reconnected, reason: FfiReconnectReason.None));
            Deliver(recorder, Event(FfiStreamStatKind.Reconnected, reason: 99));
            Assert.That(listener.Snapshot(), Is.EqualTo(new[]
            {
                $"{Reconnects} 1 {TableTag} zerobus.reconnect.reason=transient_failure",
                $"{Reconnects} 1 {TableTag} zerobus.reconnect.reason=server_rotation",
                $"{Reconnects} 1 {TableTag} zerobus.reconnect.reason=unknown",
                $"{Reconnects} 1 {TableTag} zerobus.reconnect.reason=unknown",
            }));
        });
    }

    [Test]
    public void UnknownKind_IsIgnored()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            Deliver(recorder, Event(kind: 0));
            Deliver(recorder, Event(kind: 77));
            Assert.That(listener.Snapshot(), Is.Empty);
        });
    }

    [Test]
    public void ZeroValues_AreNotRecorded()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            Deliver(recorder, BatchSent(records: 0, approximateBytes: 0, uncompressedBytes: 0));
            Assert.That(listener.Snapshot(), Is.Empty);
        });
    }

    [Test]
    public void StructSizeCoversOnlyPrefix_LaterFieldsAreNotRead()
    {
        using var listener = new StatListener();
        WithRecorder(recorder =>
        {
            // Only struct_size and kind are covered: no field after kind is read, so nothing counts.
            Deliver(recorder, BatchSent(records: 5, approximateBytes: 100, uncompressedBytes: 300, size: EndOf(nameof(CStreamStat.Kind))));
            Assert.That(listener.Snapshot(), Is.Empty);

            // Records is covered but the byte fields after it are not.
            Deliver(recorder, BatchSent(records: 5, approximateBytes: 100, uncompressedBytes: 300, size: EndOf(nameof(CStreamStat.Records))));
            Assert.That(listener.Snapshot(), Is.EqualTo(new[] { $"{Sent} 5 {TableTag}" }));
            listener.Clear();

            // A reconnect without a covered reason counts as unknown.
            Deliver(recorder, Event(FfiStreamStatKind.Reconnected, reason: FfiReconnectReason.ServerRotation, size: EndOf(nameof(CStreamStat.Kind))));
            Assert.That(listener.Snapshot(), Is.EqualTo(new[] { $"{Reconnects} 1 {TableTag} zerobus.reconnect.reason=unknown" }));
            listener.Clear();

            // struct_size alone does not cover the kind, so the event is ignored.
            Deliver(recorder, Event(FfiStreamStatKind.BatchAcked, size: EndOf(nameof(CStreamStat.StructSize))));
            Assert.That(listener.Snapshot(), Is.Empty);
        });
    }

    [Test]
    public void ThrowingListener_DoesNotEscapeTrampoline()
    {
        var threw = false;
        using var listener = new StatListener(_ =>
        {
            threw = true;
            throw new InvalidOperationException("listener failed");
        });
        // An exception that left the [UnmanagedCallersOnly] trampoline would end the process,
        // so reaching the assert shows the trampoline caught it.
        WithRecorder(recorder => Deliver(recorder, Event(FfiStreamStatKind.BatchAcked)));
        Assert.That(threw, Is.True, "the listener did not run");
    }

    [Test]
    public void InstrumentPublishedThatCreatesAStream_GetsNoCountersInsteadOfRecursing()
    {
        using var meter = new Meter($"Databricks.Zerobus.Tests.{Guid.NewGuid():N}");
        var lazy = new LazyArrowCounters(meter);
        var published = 0;
        var nested = new List<ArrowCounters>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter != meter)
                    return;
                published++;
                meterListener.EnableMeasurementEvents(instrument);
                // As a stream create from the callback asks for the counters on the same thread.
                nested.Add(lazy.Get());
            },
        };
        listener.Start();

        var counters = lazy.Get();
        Assert.That(published, Is.EqualTo(5));
        Assert.That(nested, Has.Count.EqualTo(5).And.All.SameAs(ArrowCounters.None));
        Assert.That(StreamStatRecorder.TryCreate(Table, ArrowCounters.None), Is.Null);
        Assert.That(counters, Is.Not.SameAs(ArrowCounters.None));
        Assert.That(counters.AnyEnabled, Is.True);
        Assert.That(lazy.Get(), Is.SameAs(counters));
        Assert.That(published, Is.EqualTo(5));
    }

    [Test]
    public void ThrowingInstrumentPublished_LeavesCountersOffWithoutFailing()
    {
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
        var lazy = new LazyArrowCounters(meter);
        // The first trace listener records each failure and asks for the counters again, as a listener
        // that creates a stream would. The second throws, which must not fail the create.
        var fromTrace = new List<ArrowCounters>();
        var traced = new RecordingTraceListener(onLine: () => fromTrace.Add(lazy.Get()));
        var throwing = new RecordingTraceListener(throws: true);
        Trace.Listeners.Add(traced);
        Trace.Listeners.Add(throwing);

        ArrowCounters counters = null!;
        try
        {
            Assert.DoesNotThrow(() => counters = lazy.Get());
        }
        finally
        {
            Trace.Listeners.Remove(traced);
            Trace.Listeners.Remove(throwing);
        }
        Assert.That(new[] { counters.RecordsSent, counters.BytesSent, counters.BytesUncompressed, counters.BatchesAcked, counters.Reconnects },
            Is.All.Null);
        var failures = traced.Lines.Where(line => line.Contains("listener failed")).ToArray();
        Assert.That(failures, Has.Length.EqualTo(5));
        Assert.That(failures[0], Does.Contain("zerobus.client.records.sent"));
        // The failures are traced after the create finished: inside it, the nested call would get no counters.
        Assert.That(fromTrace, Is.Not.Empty.And.All.SameAs(counters));
        // No counter is on, so a create registers no stats callback.
        Assert.That(StreamStatRecorder.TryCreate(Table, counters), Is.Null);
    }

    [Test]
    public void CounterThatFailedToPublish_IsSkippedWhileOthersCount()
    {
        using var meter = new Meter($"Databricks.Zerobus.Tests.{Guid.NewGuid():N}");
        var measured = new List<string>();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, meterListener) =>
            {
                if (instrument.Meter != meter)
                    return;
                if (instrument.Name == Sent)
                    throw new InvalidOperationException("listener failed");
                meterListener.EnableMeasurementEvents(instrument);
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, value, _, _) => measured.Add($"{instrument.Name} {value}"));
        listener.Start();

        var counters = new LazyArrowCounters(meter).Get();
        Assert.That(counters.RecordsSent, Is.Null);
        var recorder = StreamStatRecorder.TryCreate(Table, counters)!;
        Assert.That(recorder, Is.Not.Null);
        try
        {
            Deliver(recorder, BatchSent(records: 5, approximateBytes: 100, uncompressedBytes: 300));
            Assert.That(measured, Is.EqualTo(new[] { $"{Bytes} 100", $"{Uncompressed} 300" }));
        }
        finally
        {
            recorder.Release();
        }
    }

    [Test]
    public void NoListener_RegistersNoCallback()
    {
        Assert.That(StreamStatRecorder.TryCreate(Table), Is.Null);

        var config = NativeArrowInterop.ConvertConfig(null);
        NativeArrowInterop.AttachStats(ref config, null);
        Assert.That(config.StatsCallback, Is.EqualTo(IntPtr.Zero));
        Assert.That(config.StatsUserData, Is.EqualTo(IntPtr.Zero));
    }

    [Test]
    public void WithListener_RegistersCallbackAndUserData()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table);
        Assert.That(recorder, Is.Not.Null);
        try
        {
            var config = NativeArrowInterop.ConvertConfig(null);
            NativeArrowInterop.AttachStats(ref config, recorder);
            Assert.That(config.StatsCallback, Is.EqualTo((IntPtr)NativeStreamStatBridge.NativeCallback));
            Assert.That(config.StatsUserData, Is.EqualTo(recorder!.UserData));
        }
        finally
        {
            recorder!.Release();
        }
    }

#if DEBUG
    [Test]
    public void UserData_FreedOnlyAfterLastRelease()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        recorder.AddRef();
        Assert.That(recorder.RefCountForTests, Is.EqualTo(2));

        recorder.Release();
        Assert.That(recorder.HandleAllocatedForTests, Is.True, "handle freed while a stream still holds it");

        recorder.Release();
        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the last release");
    }

    [Test]
    public void Stream_FreesUserDataAfterNativeFree()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        var stream = new ZerobusArrowStream(new IntPtr(42), recorder);
        using var guard = new FakePointerGuard(stream);
        var handleDuringFree = false;
        UseFreeHook(ptr =>
        {
            Assert.That(ptr, Is.EqualTo(new IntPtr(42)));
            handleDuringFree = recorder.HandleAllocatedForTests;
        }, () => FreeNative(stream));

        Assert.That(handleDuringFree, Is.True, "handle freed before the native free");
        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the native free");
    }

    [Test]
    public void Recreate_ReplacementKeepsUserDataUntilItsFree()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        var source = new ZerobusArrowStream(new IntPtr(42), recorder);
        var replacement = new ZerobusArrowStream(IntPtr.Zero);
        using var guard = new FakePointerGuard(source, replacement);
        var freed = new List<IntPtr>();

        UseFreeHook(freed.Add, () =>
        {
            // The recreated stream shares the recorder, so the source's free must not release the handle.
            replacement.AdoptRecreatedPointer(new IntPtr(43), source.AcquireRecorderForRecreate());
            Assert.That(recorder.RefCountForTests, Is.EqualTo(2));

            source.FinishRecreate();
            Assert.That(freed, Is.EqualTo(new[] { new IntPtr(42) }));
            Assert.That(recorder.HandleAllocatedForTests, Is.True, "handle freed while the replacement is live");
            Assert.That(recorder.RefCountForTests, Is.EqualTo(1));

            FreeNative(replacement);
        });

        Assert.That(freed, Is.EqualTo(new[] { new IntPtr(42), new IntPtr(43) }));
        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the replacement's free");
    }

    [Test]
    public void PendingRecreate_KeepsUserDataAfterSourceFree()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        var source = new ZerobusArrowStream(new IntPtr(42), recorder);
        using var guard = new FakePointerGuard(source);

        UseFreeHook(_ => { }, () =>
        {
            var pending = source.AcquireRecorderForRecreate();
            // The source is freed while its recreate is still running natively.
            FreeNative(source);
            Assert.That(recorder.HandleAllocatedForTests, Is.True, "handle freed while a recreate is pending");

            // The recreate fails and reports its result.
            pending!.Release();
        });

        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the failed recreate");
    }

    [Test]
    public void Recreate_NativeFailure_ReleasesPendingReference()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        var source = new ZerobusArrowStream(new IntPtr(42), recorder);
        using var guard = new FakePointerGuard(source);
        // A null SDK handle makes the native recreate fail before it reads the source.
        using var sdk = new ZerobusSdk(IntPtr.Zero);

        var ex = Assert.Throws<ZerobusException>(() => sdk.RecreateStream(source));
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        Assert.That(recorder.RefCountForTests, Is.EqualTo(1), "the failed recreate kept its reference");

        UseFreeHook(_ => { }, () => FreeNative(source));
        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the source's free");
    }

    [Test]
    public void RecreateAsync_SchedulingFailure_ReleasesPendingReference()
    {
        using var listener = new StatListener();
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        var source = new ZerobusArrowStream(new IntPtr(42), recorder);
        using var guard = new FakePointerGuard(source);
        using var sdk = new ZerobusSdk(IntPtr.Zero);
        var refsDuringSchedule = 0;
        try
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = () =>
            {
                refsDuringSchedule = recorder.RefCountForTests;
                throw new InvalidOperationException("schedule failed");
            };
            // The fixture is unsafe, so the lambda cannot await.
            Assert.Throws<InvalidOperationException>(
                () => sdk.RecreateStreamAsync(source).WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult());
        }
        finally
        {
            NativeArrowInterop.BeforeAsyncScheduleForTest = null;
        }

        Assert.That(refsDuringSchedule, Is.EqualTo(2), "the recreate did not take its own reference");
        Assert.That(recorder.RefCountForTests, Is.EqualTo(1), "the failed recreate kept its reference");

        UseFreeHook(_ => { }, () => FreeNative(source));
        Assert.That(recorder.HandleAllocatedForTests, Is.False, "handle kept after the source's free");
    }

#endif

    // Runs body with a recorder for the test table and releases the creating reference afterwards.
    private static void WithRecorder(Action<StreamStatRecorder> body)
    {
        var recorder = StreamStatRecorder.TryCreate(Table)!;
        Assert.That(recorder, Is.Not.Null, "a listener must enable an instrument");
        try
        {
            body(recorder);
        }
        finally
        {
            recorder.Release();
        }
    }

    private static void Deliver(StreamStatRecorder recorder, CStreamStat stat)
    {
        var callback = NativeStreamStatBridge.NativeCallback;
        callback(&stat, (void*)recorder.UserData);
    }

    private static nuint EndOf(string field)
    {
        var size = field switch
        {
            nameof(CStreamStat.StructSize) => (int)IntPtr.Size,
            nameof(CStreamStat.Kind) or nameof(CStreamStat.Reason) => sizeof(int),
            _ => sizeof(ulong),
        };
        return (nuint)(Marshal.OffsetOf<CStreamStat>(field).ToInt32() + size);
    }

    private static CStreamStat Event(int kind, int reason = 0, nuint? size = null) => new()
    {
        StructSize = size ?? (nuint)Marshal.SizeOf<CStreamStat>(),
        Kind = kind,
        Reason = reason,
    };

    private static CStreamStat BatchSent(ulong records, ulong approximateBytes, ulong uncompressedBytes, nuint? size = null)
    {
        var stat = Event(FfiStreamStatKind.BatchSent, size: size);
        stat.Records = records;
        stat.ApproximateWireBytes = approximateBytes;
        stat.UncompressedBytes = uncompressedBytes;
        return stat;
    }

#if DEBUG
    // Swaps in a free hook for the duration of act, then restores the default.
    private static void UseFreeHook(Action<IntPtr> hook, Action act)
    {
        NativeArrowInterop.FreeStreamForTest = hook;
        try { act(); }
        finally { NativeArrowInterop.FreeStreamForTest = null; }
    }

#endif

    // Calls the private FreeNative, the path Dispose and FinishRecreate take. Dispose itself would close
    // the fake handle, which needs native code. The pointer is cleared so the finalizer does not free it.
    private static void FreeNative(ZerobusArrowStream stream)
    {
        var lifetime = typeof(ZerobusArrowStream).GetField("_lifetime", Flags)!.GetValue(stream)!;
        var ptrField = typeof(StreamLifetime).GetField("_ptr", Flags)!;
        var ptr = (IntPtr)ptrField.GetValue(lifetime)!;
        ptrField.SetValue(lifetime, IntPtr.Zero);
        typeof(ZerobusArrowStream).GetMethod("FreeNative", Flags)!.Invoke(stream, new object[] { ptr });
    }

    // Clears the fake native pointers on every exit, so a failed assert does not leave them
    // to the finalizer, which would pass them to the real native free.
    private sealed class FakePointerGuard(params ZerobusArrowStream[] streams) : IDisposable
    {
        public void Dispose()
        {
            var ptrField = typeof(StreamLifetime).GetField("_ptr", Flags)!;
            foreach (var stream in streams)
                ptrField.SetValue(typeof(ZerobusArrowStream).GetField("_lifetime", Flags)!.GetValue(stream)!, IntPtr.Zero);
        }
    }

    // Collects the meter's long measurements as "name value tags" strings, in callback order.
    private sealed class StatListener : IDisposable
    {
        private readonly object _lock = new();
        private readonly List<string> _items = [];
        private readonly MeterListener _listener = new();
        // Disposing a MeterListener leaves its instruments enabled, so they are disabled explicitly.
        private readonly List<Instrument> _enabled = [];

        internal StatListener(Action<Instrument>? onMeasurement = null)
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name != ZerobusMetrics.MeterName)
                    return;
                _enabled.Add(instrument);
                listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, value, tags, _) =>
            {
                onMeasurement?.Invoke(instrument);
                var parts = new List<string>();
                foreach (var tag in tags)
                    parts.Add($"{tag.Key}={tag.Value}");
                var line = parts.Count == 0
                    ? $"{instrument.Name} {value}"
                    : $"{instrument.Name} {value} {string.Join(" ", parts)}";
                lock (_lock)
                    _items.Add(line);
            });
            _listener.Start();
        }

        internal IReadOnlyList<string> Snapshot()
        {
            lock (_lock)
                return _items.ToArray();
        }

        internal void Clear()
        {
            lock (_lock)
                _items.Clear();
        }

        public void Dispose()
        {
            foreach (var instrument in _enabled)
                _listener.DisableMeasurementEvents(instrument);
            _listener.Dispose();
        }
    }

    internal sealed class RecordingTraceListener(bool throws = false, Action? onLine = null) : TraceListener
    {
        internal readonly List<string> Lines = [];
        public override void Write(string? message)
        {
            if (throws) throw new InvalidOperationException("trace listener failed");
        }
        public override void WriteLine(string? message)
        {
            if (throws) throw new InvalidOperationException("trace listener failed");
            Lines.Add(message ?? "");
            onLine?.Invoke();
        }
    }
}
