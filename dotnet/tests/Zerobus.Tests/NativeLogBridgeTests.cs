using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using Microsoft.Extensions.Logging;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
[NonParallelizable]
public class NativeLogBridgeTests
{
    private const string Core = NativeLogBridge.CoreCategory;
    private const string Native = NativeLogBridge.NativeCategory;
    private const string StreamCategory = "Databricks.Zerobus.Stream";

    [Test]
    public void ManagedCallbackFailure_UsesSdkLogger() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);

        var exception = new InvalidOperationException("callback failure");
        var message = "Zerobus: IAckCallback.OnAck threw for offset 3.";
        Assert.That(NativeLogBridge.TryLogManagedCallbackFailure(message, exception), Is.True);
        Assert.That(factory.Entries, Is.EqualTo(new[] { ("Databricks.Zerobus", LogLevel.Error, message) }));
    });

    [Test]
    public void ManagedCallbackFailure_SetterWaitsForInFlightLogAndOldFactoryGetsNoLaterLogs() => WithCleanup(() =>
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var factory = new StubLoggerFactory { OnLog = _ => { entered.Set(); release.Wait(TimeSpan.FromSeconds(10)); } };
        ZerobusSdk.SetLoggerFactory(factory);
        var exception = new InvalidOperationException("callback failure");
        try
        {
            var log = Task.Run(() => NativeLogBridge.TryLogManagedCallbackFailure("in flight", exception));
            Assert.That(entered.Wait(TimeSpan.FromSeconds(10)), Is.True);

            var setter = Task.Run(() => ZerobusSdk.SetLoggerFactory(null));
            Assert.That(setter.Wait(TimeSpan.FromMilliseconds(300)), Is.False,
                "SetLoggerFactory returned while a managed log was inside the old factory.");

            release.Set();
            Assert.That(setter.Wait(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(log.Result, Is.True);
        }
        finally
        {
            release.Set();
        }

        Assert.That(NativeLogBridge.TryLogManagedCallbackFailure("after return", exception), Is.False);
        Assert.That(factory.Entries.Select(e => e.Message), Is.EqualTo(new[] { "in flight" }));
    });

    [Test]
    public void ManagedCallbackFailure_SetterFromProviderThrowsAndDoesNotDeadlock() => WithCleanup(() =>
    {
        Exception? captured = null;
        var factory = new StubLoggerFactory
        {
            OnLog = _ =>
            {
                try { ZerobusSdk.SetLoggerFactory(null); }
                catch (Exception ex) { captured = ex; }
            },
        };
        ZerobusSdk.SetLoggerFactory(factory);
        var logged = NativeLogBridge.TryLogManagedCallbackFailure("reentry", new InvalidOperationException());
        Assert.That(logged, Is.True);
        Assert.That(captured, Is.TypeOf<InvalidOperationException>());
        Assert.That(factory.Entries.Count, Is.EqualTo(1));
    });

    [TestCase(1, LogLevel.Error)]
    [TestCase(2, LogLevel.Warning)]
    [TestCase(3, LogLevel.Information)]
    [TestCase(4, LogLevel.Debug)]
    [TestCase(5, LogLevel.Trace)]
    [TestCase(0, null)]
    [TestCase(6, null)]
    public void Levels_MapAndUnknownLevelsDrop(int level, LogLevel? expected) => WithCleanup(() =>
    {
        Assert.That(NativeLogBridge.MapLevel(level), Is.EqualTo(expected));
        var factory = new StubLoggerFactory();
        // An unknown level must drop the record, not throw inside the callback.
        var listener = new CountingThrowingTraceListener(throws: false);
        Trace.Listeners.Add(listener);
        try
        {
            ZerobusSdk.SetLoggerFactory(factory);
            Invoke(level, "levels", "level-message");
        }
        finally
        {
            Trace.Listeners.Remove(listener);
        }
        Assert.That(listener.Count, Is.Zero);
        Assert.That(factory.Entries.Where(e => e.Category == Core + ".levels"),
            Is.EqualTo(expected is null ? Array.Empty<(string, LogLevel, string)>() :
                new[] { (Core + ".levels", expected.Value, "level-message") }));
    });

    private static IEnumerable<TestCaseData> Targets()
    {
        yield return new("databricks_zerobus_ingest_sdk::stream::grpc::connection", Core + ".stream.grpc.connection");
        yield return new("databricks_zerobus_ingest_sdk", Core);
        yield return new("zerobus_ffi::logging", Native + ".logging");
        yield return new("zerobus_ffi", Native);
        yield return new("databricks_zerobus_ingest_sdk_x::a", Native);
        yield return new("other::a", Native);
    }

    [TestCaseSource(nameof(Targets))]
    public void Target_MapsToExpectedCategory(string target, string expected) =>
        Assert.That(NativeLogBridge.MapTargetToCategory(target), Is.EqualTo(expected));

    [TestCase(LogLevel.Information, LogLevel.None, false, CLogLevel.Info)]
    [TestCase(LogLevel.Warning, LogLevel.Trace, false, CLogLevel.Trace)]
    [TestCase(LogLevel.Debug, LogLevel.Information, false, CLogLevel.Debug)]
    [TestCase(LogLevel.Critical, LogLevel.Critical, false, CLogLevel.Error)]
    [TestCase(LogLevel.Warning, LogLevel.Warning, true, CLogLevel.Warn)]
    [TestCase(LogLevel.None, LogLevel.None, false, CLogLevel.Error)]
    public void MinimumLevel_ProbesBothRootsOnly(LogLevel core, LogLevel native, bool childDebug, int expected)
    {
        var factory = new StubLoggerFactory((category, level) =>
        {
            var min = category == Core ? core : category == Native ? native : childDebug ? LogLevel.Debug : LogLevel.None;
            return level >= min && min != LogLevel.None;
        });
        Assert.That(NativeLogBridge.ComputeMinLevel(factory), Is.EqualTo(expected));
        Assert.That(factory.Created.Keys, Is.EquivalentTo(new[] { Core, Native }));
    }

    [Test]
    public void Callback_MapsRecordAndHonorsCategoryFilter() => WithCleanup(() =>
    {
        var enabled = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(enabled);
        Invoke(CLogLevel.Debug, "t4", "m");
        Assert.That(enabled.Entries, Does.Contain((Core + ".t4", LogLevel.Debug, "m")));
        var disabled = new StubLoggerFactory((category, _) => category != Core + ".t4");
        ZerobusSdk.SetLoggerFactory(disabled);
        Invoke(CLogLevel.Debug, "t4", "m");
        Assert.That(disabled.Entries.Any(e => e.Category == Core + ".t4"), Is.False);
    });

    [Test]
    public unsafe void Callback_ShortRecordDropsWithoutTrace() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        var listener = new CountingThrowingTraceListener(throws: false);
        ZerobusSdk.SetLoggerFactory(factory);
        Trace.Listeners.Add(listener);
        try
        {
            Invoke(size: (nuint)(sizeof(CLogRecord) - 1));
            Assert.That(factory.Entries, Is.Empty);
            Assert.That(listener.Count, Is.Zero);
        }
        finally
        {
            Trace.Listeners.Remove(listener);
        }
    });

    [Test]
    public void Callback_NullTargetAndMessageUseDefaults() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);
        Invoke(target: null, message: null);
        Assert.That(factory.Entries, Is.EqualTo(new[] { (Native, LogLevel.Information, string.Empty) }));
    });

    [Test]
    public void Callback_PassesNativeTextAsArgumentNotTemplate() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);
        Invoke(CLogLevel.Info, "template", "value {x} and {{y}}");
        Assert.That(factory.Entries, Does.Contain((Core + ".template", LogLevel.Information, "value {x} and {{y}}")));
        Assert.That(factory.OriginalFormats, Does.Contain("{Message}"));
        Assert.That(factory.OriginalFormats, Has.All.EqualTo("{Message}"));
    });

    [Test]
    public void Callback_CreatesLoggerOncePerTarget() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory((category, _) => category != Core + ".cached");
        ZerobusSdk.SetLoggerFactory(factory);
        Invoke(CLogLevel.Info, "cached", "dropped");
        Invoke(CLogLevel.Info, "cached", "dropped");
        Invoke(CLogLevel.Info, "cached2", "first");
        Invoke(CLogLevel.Info, "cached2", "second");
        Assert.That(factory.Created[Core + ".cached"], Is.EqualTo(1));
        Assert.That(factory.Created[Core + ".cached2"], Is.EqualTo(1));
        Assert.That(factory.Entries.Count(e => e.Category == Core + ".cached2"), Is.EqualTo(2));
    });

    [TestCase("CreateLogger")]
    [TestCase("IsEnabled")]
    [TestCase("Log")]
    public void Callback_ContainsProviderAndTraceListenerExceptions(string stage) => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        var listener = new CountingThrowingTraceListener();
        Trace.Listeners.Add(listener);
        try
        {
            ZerobusSdk.SetLoggerFactory(factory);
            factory.ThrowCategory = Core + ".t5";
            factory.ThrowStage = stage;
            Invoke(CLogLevel.Info, "t5", "first");
            Assert.That(listener.Count, Is.EqualTo(1));
            Invoke(CLogLevel.Info, "t5", "second");
            Assert.That(factory.Entries, Does.Contain((Core + ".t5", LogLevel.Information, "second")));
        }
        finally
        {
            Trace.Listeners.Remove(listener);
        }
    });

    [Test]
    public void Callback_RejectsSetterAndKeepsRegistration() => WithCleanup(() =>
    {
        Exception? captured = null;
        var factory = new StubLoggerFactory
        {
            OnLog = category =>
            {
                if (category != Core + ".t6") return;
                try { ZerobusSdk.SetLoggerFactory(null); }
                catch (Exception ex) { captured = ex; }
            },
        };
        ZerobusSdk.SetLoggerFactory(factory);
        Invoke(CLogLevel.Info, "t6", "first");
        Assert.That(captured, Is.TypeOf<InvalidOperationException>());
        Invoke(CLogLevel.Info, "t6", "second");
        Assert.That(factory.Entries.Count(e => e.Category == Core + ".t6"), Is.EqualTo(2));
    });

    [Test]
    public void Callback_AfterProviderThrowsSetterWorksOnSameThread() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);
        factory.ThrowCategory = Core + ".t7";
        factory.ThrowStage = "Log";
        Invoke(CLogLevel.Info, "t7", "first");
        Assert.That(factory.ThrowStage, Is.Null);
        Assert.DoesNotThrow(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
    });

    [Test]
    public void SetLoggerFactory_WaitsForRunningDisposalLog() => WithCleanup(() =>
    {
        using var entered = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        var factory = new StubLoggerFactory
        {
            OnLog = category =>
            {
                if (category != StreamCategory) return;
                entered.Set();
                gate.Wait(TimeSpan.FromSeconds(10));
            },
        };
        ZerobusSdk.SetLoggerFactory(factory);
        var logging = Task.Run(() => StreamDiagnostics.LogDisposeFailure(new ZerobusException("close failed", false, ZerobusErrorCode.InvalidState, null)));
        Assert.That(entered.Wait(TimeSpan.FromSeconds(10)), Is.True);

        var clear = Task.Run(() => ZerobusSdk.SetLoggerFactory(null));
        Assert.That(clear.Wait(TimeSpan.FromMilliseconds(300)), Is.False,
            "SetLoggerFactory must not return while a disposal log call still uses the old factory");
        gate.Set();
        Assert.That(clear.Wait(TimeSpan.FromSeconds(10)), Is.True);
        Assert.That(logging.Wait(TimeSpan.FromSeconds(10)), Is.True);
        Assert.That(factory.Entries.Any(e => e.Category == StreamCategory), Is.True);
    });

    [Test]
    public void SetLoggerFactory_FromRunningDisposalLogThrowsInsteadOfWaiting() => WithCleanup(() =>
    {
        Exception? captured = null;
        var factory = new StubLoggerFactory
        {
            OnLog = category =>
            {
                if (category != StreamCategory) return;
                try { ZerobusSdk.SetLoggerFactory(null); }
                catch (Exception ex) { captured = ex; }
            },
        };
        ZerobusSdk.SetLoggerFactory(factory);
        var logging = Task.Run(() => StreamDiagnostics.LogDisposeFailure(new ZerobusException("close failed", false, ZerobusErrorCode.InvalidState, null)));
        Assert.That(logging.Wait(TimeSpan.FromSeconds(10)), Is.True, "a provider that re-enters the setter must not deadlock");
        Assert.That(captured, Is.TypeOf<InvalidOperationException>());
    });

    [Test]
    public void Unset_TwiceStopsCallbackDelivery() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);
        ZerobusSdk.SetLoggerFactory(null);
        Assert.DoesNotThrow(() => ZerobusSdk.SetLoggerFactory(null));
        Invoke(CLogLevel.Info, "t8", "message");
        Assert.That(factory.Entries.Any(e => e.Category == Core + ".t8"), Is.False);
    });

    [Test]
    public void Replace_DropsOldLoggerCache() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        var second = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        Invoke(CLogLevel.Info, "t9", "first");
        ZerobusSdk.SetLoggerFactory(second);
        Invoke(CLogLevel.Info, "t9", "second");
        Assert.That(first.Entries.Count(e => e.Category == Core + ".t9"), Is.EqualTo(1));
        Assert.That(second.Entries, Does.Contain((Core + ".t9", LogLevel.Information, "second")));
    });

    [Test]
    public void ProbeFailure_PropagatesAndKeepsRegistration() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var second = new StubLoggerFactory { ThrowCategory = Core, ThrowStage = "IsEnabled" };
        Assert.Throws<InvalidOperationException>(() => ZerobusSdk.SetLoggerFactory(second));
        Invoke(CLogLevel.Info, "probe", "message");
        Assert.That(first.Entries, Does.Contain((Core + ".probe", LogLevel.Information, "message")));
    });

#if DEBUG
    [Test]
    public void ManagedCallbackFailure_FailedSetWaitsForLogInRejectedFactory() => WithCleanup(() =>
    {
        using var entered = new ManualResetEventSlim();
        using var release = new ManualResetEventSlim();
        var first = new StubLoggerFactory();
        var rejected = new StubLoggerFactory { OnLog = _ => { entered.Set(); release.Wait(TimeSpan.FromSeconds(10)); } };
        ZerobusSdk.SetLoggerFactory(first);
        var exception = new InvalidOperationException("callback failure");
        Task<bool>? log = null;
        // A managed log reads the new registration while the native set runs, then the set fails.
        NativeLogBridge.NativeSetHook = (_, _) =>
        {
            log = Task.Run(() => NativeLogBridge.TryLogManagedCallbackFailure("during set", exception));
            entered.Wait(TimeSpan.FromSeconds(10));
            return new CResult { Success = false, IsRetryable = false, ErrorCode = 12 };
        };
        try
        {
            var setter = Task.Run(() => ZerobusSdk.SetLoggerFactory(rejected));
            Assert.That(entered.Wait(TimeSpan.FromSeconds(10)), Is.True);
            Assert.That(setter.Wait(TimeSpan.FromMilliseconds(300)), Is.False,
                "SetLoggerFactory threw while a managed log was inside the rejected factory.");

            release.Set();
            var ex = Assert.Throws<AggregateException>(() => setter.Wait(TimeSpan.FromSeconds(10)))!
                .InnerException as ZerobusException;
            Assert.That(ex, Is.Not.Null);
            Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidState));
            Assert.That(ex.IsRetryable, Is.False);
            Assert.That(log!.Wait(TimeSpan.FromSeconds(10)) && log.Result, Is.True);
        }
        finally
        {
            release.Set();
        }

        Assert.That(NativeLogBridge.TryLogManagedCallbackFailure("after rollback", exception), Is.True);
        Assert.That(rejected.Entries.Select(e => e.Message), Is.EqualTo(new[] { "during set" }));
        Assert.That(first.Entries.Select(e => e.Message), Is.EqualTo(new[] { "after rollback" }));
    });

    [Test]
    public void ManagedCallbackFailure_SetterWaitsOnlyForLogsInOldFactory() => WithCleanup(() =>
    {
        using var enteredOld = new ManualResetEventSlim();
        using var releaseOld = new ManualResetEventSlim();
        using var enteredNew = new ManualResetEventSlim();
        using var releaseNew = new ManualResetEventSlim();
        var oldFactory = new StubLoggerFactory { OnLog = _ => { enteredOld.Set(); releaseOld.Wait(TimeSpan.FromSeconds(10)); } };
        var newFactory = new StubLoggerFactory { OnLog = _ => { enteredNew.Set(); releaseNew.Wait(); } };
        ZerobusSdk.SetLoggerFactory(oldFactory);
        var oldRegistration = NativeLogBridge.RegistrationForTests;
        var exception = new InvalidOperationException("callback failure");
        try
        {
            var oldLog = Task.Run(() => NativeLogBridge.TryLogManagedCallbackFailure("in old", exception));
            Assert.That(enteredOld.Wait(TimeSpan.FromSeconds(10)), Is.True);
            var setter = Task.Run(() => ZerobusSdk.SetLoggerFactory(newFactory));
            Assert.That(SpinWait.SpinUntil(() => NativeLogBridge.RegistrationForTests != oldRegistration,
                TimeSpan.FromSeconds(10)), Is.True);

            // A log on the new factory stays inside it; the setter must not wait for it.
            var newLog = Task.Run(() => NativeLogBridge.TryLogManagedCallbackFailure("in new", exception));
            Assert.That(enteredNew.Wait(TimeSpan.FromSeconds(10)), Is.True);
            releaseOld.Set();
            Assert.That(setter.Wait(TimeSpan.FromSeconds(10)), Is.True,
                "SetLoggerFactory waited for a log in the new factory.");

            releaseNew.Set();
            Assert.That(oldLog.Result && newLog.Result, Is.True);
        }
        finally
        {
            releaseOld.Set();
            releaseNew.Set();
        }

        Assert.That(oldFactory.Entries.Select(e => e.Message), Is.EqualTo(new[] { "in old" }));
        Assert.That(newFactory.Entries.Select(e => e.Message), Is.EqualTo(new[] { "in new" }));
    });

    [Test]
    public void SetAndUnset_PassCallbackThenNullToNative() => WithCleanup(() =>
    {
        var calls = new List<(IntPtr Callback, int Level)>();
        NativeLogBridge.NativeSetHook = (callback, level) => { calls.Add((callback, level)); return new CResult { Success = true }; };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        ZerobusSdk.SetLoggerFactory(null);
        Assert.That(calls.Count, Is.EqualTo(2));
        Assert.That(calls[0].Callback, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(calls[1].Callback, Is.EqualTo(IntPtr.Zero));
    });

    [Test]
    public void Set_PassesProbedLevelAndReSetPassesNewLevel() => WithCleanup(() =>
    {
        var levels = new List<int>();
        NativeLogBridge.NativeSetHook = (_, level) => { levels.Add(level); return new CResult { Success = true }; };
        var min = LogLevel.Debug;
        var factory = new StubLoggerFactory((category, level) => category == Core && level >= min);
        ZerobusSdk.SetLoggerFactory(factory);
        Assert.That(levels, Is.EqualTo(new[] { CLogLevel.Debug }));
        min = LogLevel.Trace;
        ZerobusSdk.SetLoggerFactory(factory);
        Assert.That(levels, Is.EqualTo(new[] { CLogLevel.Debug, CLogLevel.Trace }));
        min = LogLevel.Warning;
        ZerobusSdk.SetLoggerFactory(factory);
        Assert.That(levels, Is.EqualTo(new[] { CLogLevel.Debug, CLogLevel.Trace, CLogLevel.Warn }));
    });

    [Test]
    public void NoLevelsEnabled_StillRegistersAtError() => WithCleanup(() =>
    {
        IntPtr callback = IntPtr.Zero;
        var level = 0;
        NativeLogBridge.NativeSetHook = (cb, min) => { callback = cb; level = min; return new CResult { Success = true }; };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory((_, _) => false));
        Assert.That(callback, Is.Not.EqualTo(IntPtr.Zero));
        Assert.That(level, Is.EqualTo(CLogLevel.Error));
    });

    [Test]
    public void FailedNativeSet_ThrowsAndKeepsOldFactory() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        var second = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var real = NativeLogBridge.NativeSetHook;
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = false, IsRetryable = false, ErrorCode = 12 };
        var ex = Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(second));
        Assert.That(ex!.IsRetryable, Is.False);
        NativeLogBridge.NativeSetHook = real;
        Invoke(CLogLevel.Info, "failed", "message");
        Assert.That(first.Entries, Does.Contain((Core + ".failed", LogLevel.Information, "message")));
        Assert.That(second.Entries.Any(e => e.Category == Core + ".failed"), Is.False);
    });

    [Test]
    public void FailedNativeSet_WaitsForLogCallOnRejectedFactory() => WithCleanup(() =>
    {
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        using var entered = new ManualResetEventSlim();
        using var gate = new ManualResetEventSlim();
        using var finished = new ManualResetEventSlim();
        var candidate = new StubLoggerFactory
        {
            OnLog = category =>
            {
                if (category != StreamCategory) return;
                entered.Set();
                gate.Wait(TimeSpan.FromSeconds(10));
                finished.Set();
            },
        };
        var real = NativeLogBridge.NativeSetHook;
        Task? logging = null;
        NativeLogBridge.NativeSetHook = (_, _) =>
        {
            // The candidate is registered during the native set, so this log call reads it.
            logging = Task.Run(() => StreamDiagnostics.LogDisposeFailure(new ZerobusException("close failed", false, ZerobusErrorCode.InvalidState, null)));
            Assert.That(entered.Wait(TimeSpan.FromSeconds(10)), Is.True);
            _ = Task.Run(() => { Thread.Sleep(300); gate.Set(); });
            return new CResult { Success = false, IsRetryable = false, ErrorCode = 12 };
        };
        try
        {
            Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(candidate));
        }
        finally
        {
            NativeLogBridge.NativeSetHook = real;
        }
        // Set before the log call releases the registration, so the setter can't return first.
        Assert.That(finished.IsSet, Is.True, "the failed set must wait for a log call on the rejected factory");
        Assert.That(logging!.Wait(TimeSpan.FromSeconds(10)), Is.True);
    });

    [Test]
    public void AbiMismatch_ThrowsBeforeNativeSetAndKeepsOldFactory() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var calls = 0;
        NativeLogBridge.NativeSetHook = (_, _) => { calls++; return new CResult { Success = true }; };
        var guard = new FfiAbiGuard(() => NativeMethods.ExpectedFfiAbiVersion + 1);
        NativeLogBridge.AbiCheckHook = guard.Ensure;
        var ex = Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(
            $"expected ABI version {NativeMethods.ExpectedFfiAbiVersion}, found {NativeMethods.ExpectedFfiAbiVersion + 1}"));
        Assert.That(calls, Is.Zero);
        Invoke(CLogLevel.Info, "abi", "message");
        Assert.That(first.Entries, Does.Contain((Core + ".abi", LogLevel.Information, "message")));
    });

    [TestCase(true)]
    [TestCase(false)]
    public void Unload_UnsetsOnlyWhenThisCopyHasARegistration(bool registered) => WithCleanup(() =>
    {
        var calls = new List<IntPtr>();
        NativeLogBridge.NativeSetHook = (callback, _) => { calls.Add(callback); return new CResult { Success = true }; };
        ZerobusSdk.SetLoggerFactory(registered ? new StubLoggerFactory() : null);
        calls.Clear();
        Assert.That(NativeLogBridge.UnsetOnUnload().IsCompleted, Is.True);
        Assert.That(NativeLogBridge.UnsetOnUnload().IsCompleted, Is.True);
        Assert.That(calls, Is.EqualTo(registered ? new[] { IntPtr.Zero } : Array.Empty<IntPtr>()));
    });

    [Test]
    public void Unload_DuringAbiCheckRejectsNewFactory() => WithCleanup(() =>
    {
        var calls = new List<IntPtr>();
        NativeLogBridge.NativeSetHook = (callback, _) => { calls.Add(callback); return new CResult { Success = true }; };
        Task? unset = null;
        NativeLogBridge.AbiCheckHook = () => unset = NativeLogBridge.UnsetOnUnload();
        var ex = Assert.Throws<InvalidOperationException>(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
        Assert.That(ex!.Message, Is.EqualTo(
            "The SDK's load context is unloading, so no new logger factory can be registered."));
        WaitForUnset(unset);
        Assert.That(calls, Is.Empty);
    });

    [Test]
    public void Unload_DuringProbeClearsOldFactoryAndRejectsNewFactory() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var calls = new List<IntPtr>();
        NativeLogBridge.NativeSetHook = (callback, _) => { calls.Add(callback); return new CResult { Success = true }; };
        Task? unset = null;
        var second = new StubLoggerFactory((_, _) => { unset ??= NativeLogBridge.UnsetOnUnload(); return true; });
        Assert.Throws<InvalidOperationException>(() => ZerobusSdk.SetLoggerFactory(second));
        WaitForUnset(unset);
        Assert.That(calls, Is.EqualTo(new[] { IntPtr.Zero }));
        Invoke(CLogLevel.Info, "unloaded", "message");
        Assert.That(first.Entries, Is.Empty);
        Assert.That(second.Entries, Is.Empty);
    });

    [Test]
    public void Unload_FromLogCallbackUnsetsOnItsOwnThread() => WithCleanup(() =>
    {
        var factory = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(factory);
        (Thread Thread, bool Pool, bool Background)? unsetThread = null;
        NativeLogBridge.NativeSetHook = (callback, _) =>
        {
            var current = Thread.CurrentThread;
            if (callback == IntPtr.Zero)
                unsetThread = (current, current.IsThreadPoolThread, current.IsBackground);
            return new CResult { Success = true };
        };
        Task? unset = null;
        factory.OnLog = _ => unset = NativeLogBridge.UnsetOnUnload();
        Invoke(CLogLevel.Info, "unload", "message");
        WaitForUnset(unset);
        Assert.That(unsetThread, Is.Not.Null);
        Assert.That(unsetThread!.Value.Thread, Is.Not.SameAs(Thread.CurrentThread));
        Assert.That(unsetThread.Value.Pool, Is.False);
        Assert.That(unsetThread.Value.Background, Is.True);
    });

    [Test]
    public void Unload_ReturnsBeforeTheNativeUnsetFinishes() => WithCleanup(() =>
    {
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = true };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        using var release = new ManualResetEventSlim();
        NativeLogBridge.NativeSetHook = (_, _) => { release.Wait(TimeSpan.FromSeconds(10)); return new CResult { Success = true }; };
        var unset = NativeLogBridge.UnsetOnUnload();
        Assert.That(unset.IsCompleted, Is.False);
        release.Set();
        WaitForUnset(unset);
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.Null);
    });

    [Test]
    public void Unload_AllowsExplicitNullSet() => WithCleanup(() =>
    {
        WaitForUnset(NativeLogBridge.UnsetOnUnload());
        var calls = new List<IntPtr>();
        NativeLogBridge.NativeSetHook = (callback, _) => { calls.Add(callback); return new CResult { Success = true }; };
        Assert.DoesNotThrow(() => ZerobusSdk.SetLoggerFactory(null));
        Assert.That(calls, Is.EqualTo(new[] { IntPtr.Zero }));
    });

    [Test]
    public void Probe_RejectsSetterAndKeepsRegistration() => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var second = new StubLoggerFactory((_, _) => { ZerobusSdk.SetLoggerFactory(null); return true; });
        var ex = Assert.Throws<InvalidOperationException>(() => ZerobusSdk.SetLoggerFactory(second));
        Assert.That(ex!.Message, Is.EqualTo(
            "ZerobusSdk.SetLoggerFactory must not be called from a logging provider. Call it from application code instead."));
        Invoke(CLogLevel.Info, "reentry", "message");
        Assert.That(first.Entries, Does.Contain((Core + ".reentry", LogLevel.Information, "message")));
        Assert.DoesNotThrow(() => ZerobusSdk.SetLoggerFactory(first));
    });

    [Test]
    public void Unload_SwallowsFailedUnset() => WithCleanup(() =>
    {
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = true };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        NativeLogBridge.NativeSetHook = (_, _) => throw new InvalidOperationException();
        Assert.DoesNotThrow(() => WaitForUnset(NativeLogBridge.UnsetOnUnload()));
    });

    [TestCase(true)]
    [TestCase(false)]
    public void ThrowingNativeSet_ThrowsAndKeepsOldFactory(bool missingExport) => WithCleanup(() =>
    {
        var first = new StubLoggerFactory();
        ZerobusSdk.SetLoggerFactory(first);
        var real = NativeLogBridge.NativeSetHook;
        NativeLogBridge.NativeSetHook = (_, _) =>
        {
            if (missingExport) throw new EntryPointNotFoundException();
            throw new InvalidOperationException();
        };
        if (missingExport)
        {
            var ex = Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
            Assert.That(ex.GrpcCode, Is.Null);
            Assert.That(ex.Message, Does.Contain(NativeMethods.RequiredFfiVersion));
            Assert.That(ex.Message, Does.Contain("SetLoggerFactory needs zerobus-ffi"));
        }
        else
        {
            Assert.Throws<InvalidOperationException>(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
        }
        NativeLogBridge.NativeSetHook = real;
        Invoke(CLogLevel.Info, "throwing", "message");
        Assert.That(first.Entries, Does.Contain((Core + ".throwing", LogLevel.Information, "message")));
    });

    [Test]
    public void KeepAlive_HoldsCurrentRegistrationAndFreesOnClear() => WithCleanup(() =>
    {
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = true };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        var first = NativeLogBridge.RegistrationForTests;
        Assert.That(first, Is.Not.Null);
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.SameAs(first));

        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        var second = NativeLogBridge.RegistrationForTests;
        Assert.That(second, Is.Not.SameAs(first));
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.SameAs(second));

        ZerobusSdk.SetLoggerFactory(null);
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.Null);
    });

    [Test]
    public void KeepAlive_FailedNativeSetOrClearKeepsOldHandle() => WithCleanup(() =>
    {
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = true };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        var first = NativeLogBridge.RegistrationForTests;
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = false, IsRetryable = false, ErrorCode = 12 };
        Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(new StubLoggerFactory()));
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.SameAs(first));
        Assert.Throws<ZerobusException>(() => ZerobusSdk.SetLoggerFactory(null));
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, Is.SameAs(first));
    });

    [TestCase(true)]
    [TestCase(false)]
    public void KeepAlive_UnloadFreesHandleOnlyAfterNativeUnset(bool unsetSucceeds) => WithCleanup(() =>
    {
        NativeLogBridge.NativeSetHook = (_, _) => new CResult { Success = true };
        ZerobusSdk.SetLoggerFactory(new StubLoggerFactory());
        var first = NativeLogBridge.RegistrationForTests;
        if (!unsetSucceeds)
            NativeLogBridge.NativeSetHook = (_, _) => throw new InvalidOperationException();
        WaitForUnset(NativeLogBridge.UnsetOnUnload());
        Assert.That(NativeLogBridge.KeepAliveTargetForTests, unsetSucceeds ? Is.Null : Is.SameAs(first));
    });

    private static void WaitForUnset(Task? unset)
    {
        Assert.That(unset, Is.Not.Null);
        Assert.That(unset!.Wait(TimeSpan.FromSeconds(10)), Is.True);
    }

#endif

    private static void WithCleanup(Action action)
    {
#if DEBUG
        var hook = NativeLogBridge.NativeSetHook;
        var abiCheck = NativeLogBridge.AbiCheckHook;
#endif
        try { action(); }
        finally
        {
#if DEBUG
            NativeLogBridge.NativeSetHook = hook;
            NativeLogBridge.AbiCheckHook = abiCheck;
            try { ZerobusSdk.SetLoggerFactory(null); }
            finally { NativeLogBridge.ResetUnloadStateForTests(); }
#else
            ZerobusSdk.SetLoggerFactory(null);
#endif
        }
    }

    private static unsafe void Invoke(
        int level = CLogLevel.Info,
        string? target = "guard",
        string? message = "message",
        nuint? size = null)
    {
        var targetPtr = target is null ? IntPtr.Zero : Marshal.StringToCoTaskMemUTF8("databricks_zerobus_ingest_sdk::" + target);
        var text = message is null ? IntPtr.Zero : Marshal.StringToCoTaskMemUTF8(message);
        try
        {
            var record = new CLogRecord { StructSize = size ?? (nuint)sizeof(CLogRecord), Level = level, Target = targetPtr, Message = text };
            NativeLogBridge.NativeCallback(&record, null);
        }
        finally
        {
            Marshal.FreeCoTaskMem(targetPtr);
            Marshal.FreeCoTaskMem(text);
        }
    }

    internal sealed class StubLoggerFactory(Func<string, LogLevel, bool>? enabled = null) : ILoggerFactory
    {
        private readonly Func<string, LogLevel, bool>? _enabled = enabled;
        public ConcurrentQueue<(string Category, LogLevel Level, string Message)> Entries { get; } = new();
        public ConcurrentDictionary<string, int> Created { get; } = new();
        public ConcurrentQueue<string?> OriginalFormats { get; } = new();
        public string? ThrowCategory { get; set; }
        public string? ThrowStage { get; set; }
        public Action<string>? OnLog { get; set; }
        public void AddProvider(ILoggerProvider provider) { }
        public void Dispose() { }
        public ILogger CreateLogger(string categoryName)
        {
            Created.AddOrUpdate(categoryName, 1, (_, n) => n + 1);
            MaybeThrow(categoryName, "CreateLogger");
            return new StubLogger(this, categoryName);
        }
        private void MaybeThrow(string category, string stage)
        {
            if (category == ThrowCategory && stage == ThrowStage)
            {
                ThrowStage = null;
                throw new InvalidOperationException();
            }
        }
        private sealed class StubLogger(StubLoggerFactory factory, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel level)
            {
                factory.MaybeThrow(category, "IsEnabled");
                return factory._enabled?.Invoke(category, level) ?? true;
            }
            public void Log<TState>(LogLevel level, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                factory.MaybeThrow(category, "Log");
                factory.OnLog?.Invoke(category);
                if (state is IReadOnlyList<KeyValuePair<string, object?>> values)
                    factory.OriginalFormats.Enqueue(values.FirstOrDefault(v => v.Key == "{OriginalFormat}").Value as string);
                factory.Entries.Enqueue((category, level, formatter(state, exception)));
            }
        }
    }

    private sealed class CountingThrowingTraceListener(bool throws = true) : TraceListener
    {
        private int _count;
        public int Count => Volatile.Read(ref _count);
        public override void Write(string? message)
        {
            Interlocked.Increment(ref _count);
            if (throws) throw new InvalidOperationException();
        }
        public override void WriteLine(string? message) => Write(message);
    }
}
