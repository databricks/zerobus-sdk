using System.Diagnostics.Metrics;

namespace Databricks.Zerobus.Native;

internal static class StreamMetrics
{
    // Keep in sync with ZEROBUS_METRIC_* in zerobus.h.
    private enum MetricKind
    {
        RecordsSent = 1,
        BytesSent = 2,
        RecordsAcknowledged = 3,
        BytesAcknowledged = 4,
        RecordsInFlight = 5,
        Reconnects = 6,
        Errors = 7,
    }

    private static readonly Lazy<Instrument[]> Instruments = new(CreateInstruments);
    private static bool s_enabled;

    private static Instrument[] CreateInstruments()
    {
        var meter = new Meter("Databricks.Zerobus", SdkVersion.Version);
        return
        [
            meter.CreateObservableCounter("zerobus.records.sent", () => Read(MetricKind.RecordsSent), "{record}"),
            meter.CreateObservableCounter("zerobus.bytes.sent", () => Read(MetricKind.BytesSent), "By"),
            meter.CreateObservableCounter("zerobus.records.acknowledged", () => Read(MetricKind.RecordsAcknowledged), "{record}"),
            meter.CreateObservableCounter("zerobus.bytes.acknowledged", () => Read(MetricKind.BytesAcknowledged), "By"),
            meter.CreateObservableGauge("zerobus.records.in_flight", () => Read(MetricKind.RecordsInFlight), "{record}"),
            meter.CreateObservableCounter("zerobus.reconnects", () => Read(MetricKind.Reconnects), "{reconnect}"),
            meter.CreateObservableCounter("zerobus.errors", () => Read(MetricKind.Errors), "{error}"),
        ];
    }

    private static long Read(MetricKind kind) => (long)Math.Min(NativeMethods.StreamMetric((int)kind), long.MaxValue);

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
