using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>
/// A local, non-consuming snapshot of one stream. Concurrent work may advance
/// the stream between the individual field reads.
/// </summary>
public sealed class StreamStats
{
    /// <summary>Number of records still awaiting acknowledgement.</summary>
    public ulong RecordsInFlight { get; }

    /// <summary>Last fully acknowledged offset, or null before the first acknowledgement.</summary>
    public long? LastAcknowledgedOffset { get; }

    /// <summary>Number of successful automatic reconnects.</summary>
    public ulong Reconnects { get; }

    /// <summary>Most recent error, retained across successful recovery, or null if none.</summary>
    public ZerobusException? LastError { get; }

    /// <summary>UTC time at which the last error was recorded, or null if none.</summary>
    public DateTimeOffset? LastErrorTimestamp { get; }

    /// <summary>Retry delay suggested by the server for the last error, if supplied.</summary>
    public TimeSpan? LastErrorRetryDelay { get; }

    private StreamStats(in CStreamStats stats)
    {
        RecordsInFlight = stats.RecordsInFlight;
        LastAcknowledgedOffset = stats.LastAckedOffset >= 0 ? stats.LastAckedOffset : null;
        Reconnects = stats.Reconnects;
        if (stats.LastErrorMessage == IntPtr.Zero) return;

        LastError = new ZerobusException(Marshal.PtrToStringUTF8(stats.LastErrorMessage)!,
            stats.LastErrorIsRetryable != 0, (ZerobusErrorCode)stats.LastErrorCode, stats.LastErrorGrpcCode);
        LastErrorTimestamp = DateTimeOffset.FromUnixTimeMilliseconds((long)stats.LastErrorTimestampMs);
        if (stats.LastErrorRetryDelayMs >= 0)
        {
            LastErrorRetryDelay = stats.LastErrorRetryDelayMs > TimeSpan.MaxValue.Ticks / TimeSpan.TicksPerMillisecond
                ? TimeSpan.MaxValue
                : TimeSpan.FromTicks(stats.LastErrorRetryDelayMs * TimeSpan.TicksPerMillisecond);
        }
    }

    internal static unsafe StreamStats Read(IntPtr stream, bool arrow)
    {
        var stats = new CStreamStats { StructSize = (nuint)sizeof(CStreamStats) };
        try
        {
            var success = arrow
                ? NativeMethods.ArrowStreamStats(stream, ref stats)
                : NativeMethods.StreamStats(stream, ref stats);
            if (success == 0) throw new ZerobusException("Unable to read stream statistics.", false);
            return new StreamStats(stats);
        }
        finally
        {
            if (stats.LastErrorMessage != IntPtr.Zero)
                NativeMethods.FreeErrorMessage(stats.LastErrorMessage);
        }
    }
}
