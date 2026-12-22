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
/// <para>
/// The FFI holds one callback per process, so the factory is process-wide too.
/// The registration object (<see cref="Registration"/>) is immutable and
/// published with a volatile write; each callback invocation reads
/// it once, so a running callback never mixes old and new factories.
/// </para>
/// <para>
/// <see cref="SetLoggerFactory"/> serializes setters with a lock held over the
/// swap and the native set. If the native set fails, the previous registration
/// is put back.
/// </para>
/// <para>
/// After this load context starts unloading, a non-null factory throws
/// InvalidOperationException. The unload handler subscribes on the first
/// SetLoggerFactory call. An unload that started before that call is not
/// replayed; call SetLoggerFactory(null) yourself in that case. While a
/// registration is set, a strong handle to it keeps the load context alive.
/// </para>
/// <para>
/// The native side delivers records on one thread (zerobus-ffi-log) through a
/// bounded queue (4096). The trampoline never throws across the native
/// boundary; a throwing provider or trace listener only loses that record.
/// </para>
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
    // Written with a volatile write before UnsetOnUnload takes s_lock; the
    // setter reads it under s_lock.
    private static bool s_unloading;

    [ThreadStatic]
    private static bool s_inProbe;

    /// <summary>
    /// True while a trampoline runs on this thread. Logging providers must not
    /// call <see cref="SetLoggerFactory"/> from a callback; the native set
    /// cannot keep its "the old callback is not called again" promise for the
    /// call that is still running.
    /// </summary>
    [ThreadStatic]
    private static bool s_inCallback;

    /// <summary>
    /// One immutable registration: the factory and a logger cache keyed by
    /// native target. A new registration on every set clears the cache.
    /// </summary>
    private sealed class Registration
    {
        public Registration(ILoggerFactory factory) => Factory = factory;

        public ILoggerFactory Factory { get; }

        public ConcurrentDictionary<string, ILogger> Loggers { get; } = new();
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
    internal static void SetLoggerFactory(ILoggerFactory? loggerFactory) =>
        SetLoggerFactoryCore(loggerFactory, allowProbeReentry: false);

    private static void SetLoggerFactoryCore(ILoggerFactory? loggerFactory, bool allowProbeReentry)
    {
        if (s_inCallback || (s_inProbe && !allowProbeReentry))
        {
            throw new InvalidOperationException(
                "ZerobusSdk.SetLoggerFactory must not be called from a logging provider. Call it from application code instead.");
        }

        EnsureUnloadHandler();

        // Same check as Build and GetToken: reject a library with another ABI
        // before the first other native call. It throws before any swap, so
        // the registration stays unchanged.
        AbiCheckHook();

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

            // A provider can start unloading on this thread during the probe.
            // The unload handler can then reenter this lock and clear the old
            // registration, so read it only after the probe finishes.
            ThrowIfUnloading(loggerFactory);
            var old = Volatile.Read(ref s_registration);
            Volatile.Write(ref s_registration, loggerFactory is null ? null : new Registration(loggerFactory));

            CResult result;
            try
            {
                result = NativeSetHook(loggerFactory is null ? IntPtr.Zero : (IntPtr)NativeCallback, minLevel);
            }
            catch (EntryPointNotFoundException ex)
            {
                Volatile.Write(ref s_registration, old);
                throw LogCallbackRequiresNewerFfi(ex);
            }
            catch
            {
                // For example a TypeInitializationException when the native
                // library is missing or has a different ABI.
                Volatile.Write(ref s_registration, old);
                throw;
            }

            if (!result.Success)
            {
                Volatile.Write(ref s_registration, old);
                var ex = NativeInterop.ToException(ref result)
                         ?? new ZerobusException("zerobus_set_log_callback failed", isRetryable: false);
                throw ex;
            }

            UpdateKeepAlive();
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

    private static void ThrowIfUnloading(ILoggerFactory? loggerFactory)
    {
        if (Volatile.Read(ref s_unloading) && loggerFactory is not null)
        {
            throw new InvalidOperationException(
                "The SDK's load context is unloading, so no new logger factory can be registered.");
        }
    }

    /// <summary>
    /// Test seam around the ABI check in all build configurations. The default
    /// calls <see cref="NativeMethods.EnsureFfiAbi"/>. Tests must restore it in finally.
    /// </summary>
    internal static Action AbiCheckHook { get; set; } = NativeMethods.EnsureFfiAbi;

    /// <summary>
    /// Test seam around the native set in all build configurations. The default
    /// performs the real P/Invoke. Tests may record arguments, return a failed
    /// <see cref="CResult"/>, or throw <see cref="EntryPointNotFoundException"/>;
    /// tests must restore it in finally.
    /// </summary>
    internal static Func<IntPtr, int, CResult> NativeSetHook { get; set; } = RealNativeSet;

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
            isRetryable: false);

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
    /// The unload handler. Unsets the native callback only when this copy of
    /// the SDK has a registration. A copy that never set a factory, or last
    /// set <c>null</c>, leaves the native callback alone, so it does not clear
    /// a callback that another load context set. Never throws.
    /// </summary>
    internal static void UnsetOnUnload()
    {
        Volatile.Write(ref s_unloading, true);

        // From inside a log callback, a setter on another thread can hold
        // s_lock while the native set waits for this callback to return, so
        // never wait on s_lock here. SetLoggerFactoryCore would also throw
        // (s_inCallback). Unset on a pool thread instead; the queued delegate
        // keeps this load context alive until it runs.
        if (s_inCallback)
        {
            ThreadPool.UnsafeQueueUserWorkItem(static _ => UnsetOnUnload(), null);
            return;
        }

        try
        {
            lock (s_lock)
            {
                if (Volatile.Read(ref s_registration) is not null)
                    SetLoggerFactoryCore(null, allowProbeReentry: true);
            }
        }
        catch
        {
            // An unload must not throw; stderr output stays as it is.
        }
    }

    /// <summary>Tests must reset the unload state in finally.</summary>
    internal static void ResetUnloadStateForTests()
    {
        lock (s_lock)
        {
            Volatile.Write(ref s_unloading, false);
        }
    }
}
