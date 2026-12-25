// Routes native Rust core log events to a Microsoft.Extensions.Logging
// ILoggerFactory through the FFI log callback (zerobus_set_log_callback).

using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Loader;
using Microsoft.Extensions.Logging;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Bridges the process-wide FFI log callback to an <see cref="ILoggerFactory"/>.
/// </summary>
/// <remarks>
/// The factory is process-wide. Setters serialize the swap and restore the old
/// registration on failure. Each callback reads one registration: an immutable
/// factory and logger cache, plus a count of managed logs.
/// See the README logging section for delivery and lifetime rules.
/// </remarks>
internal static unsafe class NativeLogBridge
{
    /// <summary>Root category for core SDK targets (databricks_zerobus_ingest_sdk).</summary>
    internal const string CoreCategory = "Databricks.Zerobus.Core";

    /// <summary>Root category for FFI targets (zerobus_ffi) and for unknown targets.</summary>
    internal const string NativeCategory = "Databricks.Zerobus.Native";

    /// <summary>The FFI version that added zerobus_set_log_callback.</summary>
    internal const string RequiredFfiVersion = "2.0.0";

    private const string CoreTargetPrefix = "databricks_zerobus_ingest_sdk::";
    private const string NativeTargetPrefix = "zerobus_ffi::";

    private static readonly object s_lock = new();
    private static Registration? s_registration;
    // A strong handle to the registered Registration, held while the native
    // side has our callback. Registration is a type of this assembly, so the
    // handle keeps a collectible load context alive. If its Unloading event
    // is missed, the context leaks instead of being freed while native code
    // still calls into it. Written only under s_lock.
    private static GCHandle s_keepAlive;
    private static bool s_unloadHandlerRegistered;
    // Written with a volatile write before UnsetOnUnload starts the unset
    // thread; the setter reads it under s_lock.
    private static bool s_unloading;

    [ThreadStatic]
    private static bool s_inProbe;

    /// <summary>
    /// True while a native log trampoline or a managed callback-failure log runs
    /// on this thread. Logging providers must not
    /// call <see cref="SetLoggerFactory"/> from a callback; the native set
    /// cannot keep its "the old callback is not called again" promise for the
    /// call that is still running.
    /// </summary>
    [ThreadStatic]
    private static bool s_inCallback;

    /// <summary>
    /// One registration: an immutable factory and logger cache keyed by native
    /// target, plus a count of managed logs. A new registration on every set
    /// clears the cache.
    /// </summary>
    private sealed class Registration
    {
        public Registration(ILoggerFactory factory) => Factory = factory;

        public ILoggerFactory Factory { get; }

        public ConcurrentDictionary<string, ILogger> Loggers { get; } = new();

        // Managed callback-failure logs that use this registration. The setter
        // drains it after the registration is retired, so no log reaches this
        // factory after the setter returns.
        public int ManagedLogsInFlight;
    }

    /// <summary>
    /// Routes native log events to <paramref name="loggerFactory"/>. Process-wide;
    /// the last call wins. <c>null</c> unregisters. See
    /// <see cref="ZerobusSdk.SetLoggerFactory(ILoggerFactory?)"/> for the full
    /// behavior contract.
    /// </summary>
    /// <exception cref="InvalidOperationException">
    /// Called from a logging provider callback or level probe, or a non-null
    /// factory is set after this load context starts unloading.
    /// </exception>
    /// <exception cref="ZerobusException">
    /// Non-retryable: the loaded native library has another ABI version, the
    /// native set failed, or the library does not export
    /// zerobus_set_log_callback.
    /// </exception>
    internal static void SetLoggerFactory(ILoggerFactory? loggerFactory)
    {
        if (s_inCallback || s_inProbe)
        {
            throw new InvalidOperationException(
                "ZerobusSdk.SetLoggerFactory must not be called from a logging provider. Call it from application code instead.");
        }

        EnsureUnloadHandler();

        // Same check as Build and GetToken: reject a library with another ABI
        // before the first other native call. It throws before any swap, so
        // the registration stays unchanged.
#if DEBUG
        AbiCheckHook();
#else
        NativeMethods.EnsureFfiAbi();
#endif

        lock (s_lock)
        {
            ThrowIfUnloading(loggerFactory);

            // The probe runs before any swap, so a throwing probe leaves the
            // registration unchanged. Providers cannot reenter the setter.
            var minLevel = CLogLevel.Error;
            if (loggerFactory is not null)
            {
                s_inProbe = true;
                try { minLevel = ComputeMinLevel(loggerFactory); }
                finally { s_inProbe = false; }
            }

            // A provider can start unloading during the probe. The unset
            // thread waits for this lock, so reject the new factory here.
            ThrowIfUnloading(loggerFactory);
            var old = Volatile.Read(ref s_registration);
            Volatile.Write(ref s_registration, loggerFactory is null ? null : new Registration(loggerFactory));

            CResult result;
            try
            {
#if DEBUG
                result = NativeSetHook(loggerFactory is null ? IntPtr.Zero : (IntPtr)NativeCallback, minLevel);
#else
                result = RealNativeSet(loggerFactory is null ? IntPtr.Zero : (IntPtr)NativeCallback, minLevel);
#endif
            }
            catch (EntryPointNotFoundException ex)
            {
                RollBack(old);
                throw LogCallbackRequiresNewerFfi(ex);
            }
            catch
            {
                // For example a TypeInitializationException when the native
                // library is missing or has a different ABI.
                RollBack(old);
                throw;
            }

            if (!result.Success)
            {
                RollBack(old);
                var ex = NativeInterop.ToException(ref result)
                         ?? new ZerobusException("zerobus_set_log_callback failed", isRetryable: false);
                throw ex;
            }

            UpdateKeepAlive();
            DrainManagedLogs(old);
        }
    }

    /// <summary>
    /// Restores <paramref name="old"/> after a failed native set, then drains the
    /// rejected registration: a managed log may have read it during the set.
    /// Called under s_lock.
    /// </summary>
    private static void RollBack(Registration? old)
    {
        var rejected = Volatile.Read(ref s_registration);
        Volatile.Write(ref s_registration, old);
        DrainManagedLogs(rejected);
    }

    /// <summary>
    /// Waits until no managed callback-failure log uses <paramref name="retired"/>,
    /// which is no longer s_registration. Called under s_lock. Those logs never take
    /// s_lock, so this cannot deadlock. A new log backs out of a retired registration,
    /// so only logs already inside its factory are waited for. A log that blocks in its
    /// provider blocks this call, as a running native log blocks the native set.
    /// </summary>
    private static void DrainManagedLogs(Registration? retired)
    {
        if (retired is null)
            return;
        Thread.MemoryBarrier();
        while (Volatile.Read(ref retired.ManagedLogsInFlight) != 0)
            Thread.Sleep(1);
    }

    /// <summary>Logs a managed callback failure through the configured SDK logger.</summary>
    /// <returns><c>true</c> when a configured logger handled the failure.</returns>
    internal static bool TryLogManagedCallbackFailure(string message, Exception exception)
    {
        // Count the log on its registration, then check that it is still current, so
        // SetLoggerFactory either drains this log or this log sees the swap and retries.
        Registration? registration;
        while (true)
        {
            registration = Volatile.Read(ref s_registration);
            if (registration is null)
                return false;
            Interlocked.Increment(ref registration.ManagedLogsInFlight);
            if (ReferenceEquals(Volatile.Read(ref s_registration), registration))
                break;
            Interlocked.Decrement(ref registration.ManagedLogsInFlight);
        }

        // Same re-entry rule as a native log call: a setter from a provider throws.
        var previousInCallback = s_inCallback;
        s_inCallback = true;
        try
        {
            const string category = "Databricks.Zerobus";
            var logger = registration.Loggers.GetOrAdd(
                category,
                static (name, factory) => factory.CreateLogger(name),
                registration.Factory);
            if (logger.IsEnabled(LogLevel.Error))
                logger.Log(LogLevel.Error, default, message, exception, static (state, _) => state);
            return true;
        }
        catch
        {
            return false;
        }
        finally
        {
            s_inCallback = previousInCallback;
            Interlocked.Decrement(ref registration.ManagedLogsInFlight);
        }
    }

    /// <summary>
    /// Holds the current registration after a successful native set, or
    /// frees the handle after a successful clear. Called under s_lock.
    /// A failed set or clear keeps the old handle, since the native side
    /// keeps the old callback.
    /// </summary>
    private static void UpdateKeepAlive()
    {
        if (s_keepAlive.IsAllocated)
            s_keepAlive.Free();
        if (Volatile.Read(ref s_registration) is { } registration)
            s_keepAlive = GCHandle.Alloc(registration);
    }

#if DEBUG
    /// <summary>For tests: the registration the keep-alive handle holds, or <c>null</c>.</summary>
    internal static object? KeepAliveTargetForTests
    {
        get
        {
            lock (s_lock)
            {
                return s_keepAlive.IsAllocated ? s_keepAlive.Target : null;
            }
        }
    }

    /// <summary>For tests: the current registration, or <c>null</c>.</summary>
    internal static object? RegistrationForTests => Volatile.Read(ref s_registration);
#endif

    private static void ThrowIfUnloading(ILoggerFactory? loggerFactory)
    {
        if (Volatile.Read(ref s_unloading) && loggerFactory is not null)
        {
            throw new InvalidOperationException(
                "The SDK's load context is unloading, so no new logger factory can be registered.");
        }
    }

#if DEBUG
    /// <summary>Test seam for the ABI check. Tests must restore it in finally.</summary>
    internal static Action AbiCheckHook { get; set; } = NativeMethods.EnsureFfiAbi;

    /// <summary>Test seam for the native set. Tests must restore it in finally.</summary>
    internal static Func<IntPtr, int, CResult> NativeSetHook { get; set; } = RealNativeSet;
#endif

    private static CResult RealNativeSet(IntPtr callback, int minLevel)
    {
        var result = CResult.Create();
        _ = NativeMethods.SetLogCallback(callback, minLevel, IntPtr.Zero, IntPtr.Zero, ref result);
        return result;
    }

    /// <summary>
    /// Maps a missing zerobus_set_log_callback export (an older native library
    /// on the search path) to a non-retryable <see cref="ZerobusException"/> that
    /// names the FFI version needed. Same pattern as
    /// <see cref="NativeMethods.CheckAbiVersion"/>.
    /// </summary>
    internal static ZerobusException LogCallbackRequiresNewerFfi(EntryPointNotFoundException exception) =>
        new(
            $"The loaded zerobus_ffi native library does not export zerobus_set_log_callback: {exception.Message}. zerobus_set_log_callback needs zerobus-ffi {RequiredFfiVersion} or later. Install the native library that matches this SDK version.",
            isRetryable: false,
            ZerobusErrorCode.InvalidArgument,
            null);

    /// <summary>
    /// Picks the most verbose level enabled on either root category
    /// (Databricks.Zerobus.Core or Databricks.Zerobus.Native). If none is
    /// enabled, returns CLogLevel.Error, so the callback still replaces stderr
    /// output. Probe exceptions propagate to the caller; the registration stays
    /// unchanged.
    /// </summary>
    internal static int ComputeMinLevel(ILoggerFactory factory)
    {
        var best = 0; // 0 = nothing enabled
        foreach (var root in new[] { CoreCategory, NativeCategory })
        {
            var logger = factory.CreateLogger(root);
            // Most verbose first; the first enabled level wins.
            for (var level = CLogLevel.Trace; level >= CLogLevel.Error; level--)
            {
                if (logger.IsEnabled(MapLevel(level)!.Value))
                {
                    best = Math.Max(best, level);
                    break;
                }
            }
        }

        return best == 0 ? CLogLevel.Error : best;
    }

    /// <summary>Maps an FFI log level to <see cref="LogLevel"/>; unknown values drop the record.</summary>
    internal static LogLevel? MapLevel(int level) => level switch
    {
        CLogLevel.Error => LogLevel.Error,
        CLogLevel.Warn => LogLevel.Warning,
        CLogLevel.Info => LogLevel.Information,
        CLogLevel.Debug => LogLevel.Debug,
        CLogLevel.Trace => LogLevel.Trace,
        _ => null,
    };

    /// <summary>
    /// Maps a native event target to an ILogger category. The target must match
    /// at a :: boundary. Any other target maps to <see cref="NativeCategory"/>
    /// exactly (no suffix), so unknown targets land under the FFI root filter.
    /// </summary>
    internal static string MapTargetToCategory(string target)
    {
        if (target == "databricks_zerobus_ingest_sdk")
            return CoreCategory;
        if (target == "zerobus_ffi")
            return NativeCategory;
        if (target.StartsWith(CoreTargetPrefix, StringComparison.Ordinal))
            return CoreCategory + "." + target[CoreTargetPrefix.Length..].Replace("::", ".");
        if (target.StartsWith(NativeTargetPrefix, StringComparison.Ordinal))
            return NativeCategory + "." + target[NativeTargetPrefix.Length..].Replace("::", ".");
        return NativeCategory;
    }

    /// <summary>
    /// The trampoline function pointer, the same pointer passed to the native
    /// set. Exposed so tests can invoke the trampoline with a test-built record.
    /// </summary>
    internal static unsafe delegate* unmanaged[Cdecl]<CLogRecord*, void*, void> NativeCallback =>
        (delegate* unmanaged[Cdecl]<CLogRecord*, void*, void>)&OnLogNative;

    [UnmanagedCallersOnly(CallConvs = new[] { typeof(CallConvCdecl) })]
    private static unsafe void OnLogNative(CLogRecord* record, void* userData)
    {
        s_inCallback = true;
        try
        {
            DispatchLog(record);
        }
        catch (Exception ex)
        {
            // Never let an exception unwind across the native boundary: it
            // would end the process. Report through Trace instead, inside its
            // own try/catch so a throwing trace listener cannot escape either.
            try
            {
                Trace.TraceError($"Zerobus: native log callback threw: {ex}");
            }
            catch
            {
                // A failing trace listener must not unwind either.
            }
        }
        finally
        {
            s_inCallback = false;
        }
    }

    private static unsafe void DispatchLog(CLogRecord* record)
    {
        var registration = Volatile.Read(ref s_registration);
        if (registration is null || record is null)
            return;

        if (record->StructSize < (nuint)sizeof(CLogRecord))
            return;

        var level = MapLevel(record->Level);
        if (level is null)
            return;

        var target = record->Target == IntPtr.Zero
            ? string.Empty
            : Marshal.PtrToStringUTF8(record->Target) ?? string.Empty;
        // Keyed by the native target, so the category string is built only on
        // a cache miss, not per record.
        var logger = registration.Loggers.GetOrAdd(
            target,
            static (nativeTarget, factory) => factory.CreateLogger(MapTargetToCategory(nativeTarget)),
            registration.Factory);

        // Per-category gate; skip the message copy for a filtered category.
        if (!logger.IsEnabled(level.Value))
            return;

        // The native strings are valid only during this call, so copy now.
        var message = record->Message == IntPtr.Zero
            ? string.Empty
            : Marshal.PtrToStringUTF8(record->Message) ?? string.Empty;
        s_logMessage[record->Level](logger, message, null);
    }

    /// <summary>
    /// One cached "{Message}" writer per FFI level, indexed by CLogLevel. The
    /// native text is the argument, never the template, so braces in it reach
    /// the provider unchanged and every record shares one template. The
    /// caller checks IsEnabled first.
    /// </summary>
    private static readonly Action<ILogger, string, Exception?>[] s_logMessage = CreateLogMessages();

    private static Action<ILogger, string, Exception?>[] CreateLogMessages()
    {
        var writers = new Action<ILogger, string, Exception?>[CLogLevel.Trace + 1];
        for (var level = CLogLevel.Error; level <= CLogLevel.Trace; level++)
        {
            writers[level] = LoggerMessage.Define<string>(
                MapLevel(level)!.Value,
                default,
                "{Message}",
                new LogDefineOptions { SkipEnabledCheck = true });
        }

        return writers;
    }

    /// <summary>
    /// On a collectible AssemblyLoadContext unload, unregister the callback so
    /// the native side never calls freed code. Registered once. The default
    /// context is not collectible, so an app keeps its factory until exit.
    /// The native callback is one per process, so one load context per process
    /// owns it; see <see cref="UnsetOnUnload"/>.
    /// </summary>
    private static void EnsureUnloadHandler()
    {
        if (s_unloadHandlerRegistered)
            return;

        lock (s_lock)
        {
            if (s_unloadHandlerRegistered)
                return;

            var context = AssemblyLoadContext.GetLoadContext(typeof(NativeLogBridge).Assembly);
            if (context is { IsCollectible: true })
            {
                context.Unloading += _ => UnsetOnUnload();
            }

            s_unloadHandlerRegistered = true;
        }
    }

    /// <summary>
    /// How long the unload handler waits for the unset thread. The unset
    /// normally finishes well inside it. Two things can make Unload() return
    /// first: a running log call that blocks the native clear, or a
    /// SetLoggerFactory call on another thread that holds the bridge lock.
    /// </summary>
    private static readonly TimeSpan UnloadUnsetWait = TimeSpan.FromSeconds(1);

    /// <summary>
    /// The unload handler. Runs the unset on its own background thread and
    /// waits for it for at most <see cref="UnloadUnsetWait"/>. The unset
    /// clears the native callback only when this copy of the SDK has a
    /// registration. A copy that never set a factory, or last set
    /// <c>null</c>, leaves the native callback alone, so it does not clear a
    /// callback that another load context set. Never throws. The task
    /// completes when the unset is done; the unload handler ignores it.
    /// </summary>
    internal static Task UnsetOnUnload()
    {
        Volatile.Write(ref s_unloading, true);

        // The unset takes s_lock, and the native clear waits for a running
        // log call. On the Unload() caller's thread, a provider that waits for
        // that thread, or for a lock it holds, would hang Unload(). Inside a
        // log callback, a setter on another thread can hold s_lock while its
        // native set waits for this callback. So never unset on the calling
        // thread. A dedicated thread, not a pool thread: a starved pool could
        // start the unset after the bounded wait, and it would then clear a
        // factory that another load context set in the meantime. The thread
        // delegate keeps this load context alive until it runs. A bounded
        // wait keeps "unload, then set in another load context" safe in the
        // normal case. Do not wait inside a log callback (same reason) or
        // while this thread holds s_lock (a probe), since the unset needs
        // both to finish.
        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thread = new Thread(() =>
        {
            Unset();
            done.SetResult();
        })
        {
            IsBackground = true,
            Name = "Zerobus logger unload",
        };
        try
        {
            thread.UnsafeStart();
        }
        catch
        {
            // No thread, no unset; an unload must not throw.
            done.SetResult();
            return done.Task;
        }

        if (!s_inCallback && !Monitor.IsEntered(s_lock))
            done.Task.Wait(UnloadUnsetWait);
        return done.Task;
    }

    private static void Unset()
    {
        try
        {
            lock (s_lock)
            {
                if (Volatile.Read(ref s_registration) is not null)
                    SetLoggerFactory(null);
            }
        }
        catch
        {
            // An unload must not throw; stderr output stays as it is.
        }
    }

#if DEBUG
    /// <summary>Tests must reset the unload state in finally.</summary>
    internal static void ResetUnloadStateForTests()
    {
        lock (s_lock)
        {
            Volatile.Write(ref s_unloading, false);
        }
    }
#endif
}
