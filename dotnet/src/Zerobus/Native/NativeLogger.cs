using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;

namespace Databricks.Zerobus.Native;

// There is a single tracing sink for the whole native library. Each SDK using
// the same factory owns one reference until its last pending create finishes.
internal sealed class NativeLogger : IDisposable
{
    private static readonly object Gate = new();
    private static NativeLogger? s_current;
    private readonly ILoggerFactory _factory;
    private readonly ILogger _logger;
    private readonly Channel<Entry> _queue = Channel.CreateBounded<Entry>(new BoundedChannelOptions(1024)
    {
        SingleReader = true,
        AllowSynchronousContinuations = false,
        FullMode = BoundedChannelFullMode.DropWrite,
    });
    private int _references = 1;

    private readonly record struct Entry(LogLevel Level, string Target, string Message, Exception? Error);

    private NativeLogger(ILoggerFactory factory, ILogger logger)
    {
        _factory = factory;
        _logger = logger;
    }

    internal static unsafe NativeLogger Register(ILoggerFactory factory)
    {
        // Neither the native callback nor a thread holding Gate calls application code.
        var logger = factory.CreateLogger("Databricks.Zerobus");
        var minimum = LogLevel.Trace;
        while (minimum < LogLevel.Error && !logger.IsEnabled(minimum)) minimum++;

        lock (Gate)
        {
            if (s_current is { } current)
            {
                if (!ReferenceEquals(current._factory, factory))
                    throw new InvalidOperationException("All active Zerobus SDKs with logging enabled must share one ILoggerFactory.");
                current._references++;
                return current;
            }

            var registration = new NativeLogger(factory, logger);
            delegate* unmanaged[Cdecl]<int, IntPtr, nuint, IntPtr, nuint, IntPtr, void> callback = &OnLog;
            if (NativeMethods.SetLogCallback((int)minimum, (IntPtr)callback, IntPtr.Zero, IntPtr.Zero) == 0)
                throw new InvalidOperationException("The native Zerobus logger could not be registered.");

            Volatile.Write(ref s_current, registration);
            // Do not retain the builder's ExecutionContext or run the user's logger on
            // a native SDK thread, even if events arrived before the reader started.
            ThreadPool.UnsafeQueueUserWorkItem(static item => _ = item.DrainAsync(), registration, preferLocal: false);
            return registration;
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static void OnLog(int level, IntPtr target, nuint targetLength, IntPtr message, nuint messageLength, IntPtr userData)
    {
        try
        {
            Volatile.Read(ref s_current)?._queue.Writer.TryWrite(new(
                (LogLevel)level,
                Marshal.PtrToStringUTF8(target, checked((int)targetLength))!,
                Marshal.PtrToStringUTF8(message, checked((int)messageLength))!,
                null));
        }
        catch
        {
            // Never unwind into Rust.
        }
    }

    internal static void LogError(string message, Exception exception)
    {
        try
        {
            Volatile.Read(ref s_current)?._queue.Writer.TryWrite(new(
                LogLevel.Error, "Databricks.Zerobus", message, exception));
        }
        catch
        {
            // Preserve the original callback or disposal failure.
        }
    }

    private async Task DrainAsync()
    {
        await foreach (var entry in _queue.Reader.ReadAllAsync().ConfigureAwait(false))
        {
            try
            {
                if (_logger.IsEnabled(entry.Level))
                    _logger.Log(entry.Level, entry.Error, "[{Target}] {Message}", entry.Target, entry.Message);
            }
            catch
            {
                // A provider failure must not stop the reader or affect ingestion.
            }
        }
    }

    public void Dispose()
    {
        lock (Gate)
        {
            if (--_references != 0) return;
            NativeMethods.SetLogCallback(0, IntPtr.Zero, IntPtr.Zero, IntPtr.Zero);
            Volatile.Write(ref s_current, null);
            _queue.Writer.TryComplete();
        }
    }
}
