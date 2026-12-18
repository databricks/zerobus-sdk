using System.Diagnostics.Metrics;

namespace Databricks.Zerobus.Native;

internal static class StreamMetrics
{
    private static readonly Lazy<Instrument[]> Instruments = new(CreateInstruments);
    private static bool s_enabled;

    private static Instrument[] CreateInstruments()
    {
        var meter = new Meter("Databricks.Zerobus", SdkVersion.Version);
        return
        [
            meter.CreateObservableCounter("zerobus.records.sent", () => Read(1), "{record}"),
            meter.CreateObservableCounter("zerobus.bytes.sent", () => Read(2), "By"),
            meter.CreateObservableCounter("zerobus.records.acknowledged", () => Read(3), "{record}"),
            meter.CreateObservableCounter("zerobus.bytes.acknowledged", () => Read(4), "By"),
            meter.CreateObservableGauge("zerobus.records.in_flight", () => Read(5), "{record}"),
            meter.CreateObservableCounter("zerobus.reconnects", () => Read(6), "{reconnect}"),
            meter.CreateObservableCounter("zerobus.errors", () => Read(7), "{error}"),
        ];
    }

    private static long Read(int kind) => (long)Math.Min(NativeMethods.StreamMetric(kind), long.MaxValue);

    // Publish before stream creation, outside the SDK lifetime lock. Meter listeners
    // can run arbitrary user code synchronously when an instrument is published.
    internal static void EnableIfListening()
    {
        if (Volatile.Read(ref s_enabled)) return;
        try
        {
            if (!Instruments.Value.Any(static instrument => instrument.Enabled)) return;
            NativeMethods.EnableStreamMetrics();
            Volatile.Write(ref s_enabled, true);
        }
        catch
        {
            // A failing listener must not prevent stream creation.
        }
    }
}
