using System.Diagnostics;
using System.Diagnostics.Metrics;

namespace Databricks.Zerobus;

/// <summary>
/// The meter of the <c>System.Diagnostics.Metrics</c> instruments that the SDK publishes (Beta).
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// <para>
/// Only Arrow Flight streams report the five event counters. They report them only if a
/// listener for <see cref="MeterName"/> is enabled when the stream is created. A recreated
/// stream reports those counters only if its source did. All stream kinds report the errors
/// counter, the records-in-flight gauge and the stream reconnects gauge. The gauges read streams
/// only when a listener collects. Each reports one value per table and stream kind, and skips a
/// stream that is closing, closed, failed, being recreated or disposed. So the reconnects gauge
/// can go down; for a monotonic count on Arrow streams, use the reconnects event counter. See the
/// README "Metrics" section.
/// </para>
/// <para>
/// An Arrow event counter listener's measurement callback runs inline on an SDK IO thread. Return
/// from it at once, and do not call SDK methods from it. Do not hold a lock that the callback needs
/// while you dispose a stream, because the last free waits for running callbacks. Aggregating
/// listeners, such as the OpenTelemetry SDK, are safe. Error counter callbacks run inline on the
/// thread reporting the error, after the stream released its locks; they must also return at
/// once and must not call SDK methods. Do not hold a lock that your <c>InstrumentPublished</c>
/// callback needs while you create a stream: the first create runs that callback, and other
/// creates wait for it. The callback may create a stream, but must not wait for an async create
/// it starts. An Arrow stream that the callback creates may report no Arrow event counters. A
/// stream that the callback creates may count no errors until another stream is created.
/// </para>
/// <para>
/// The <c>records.sent</c>, <c>bytes.sent</c> and <c>bytes.uncompressed</c> counters can
/// undercount. A batch canceled before its final frame, or one whose IPC stats cannot be read,
/// adds nothing to them. An acknowledged batch can have no send report.
/// </para>
/// </remarks>
public static class ZerobusMetrics
{
    /// <summary>
    /// (Beta) The meter name. Pass it to <c>MeterListener.InstrumentPublished</c> filtering or to
    /// <c>MeterProviderBuilder.AddMeter</c>.
    /// </summary>
    public const string MeterName = "Databricks.Zerobus";

    internal static readonly Meter Meter = new(MeterName, SdkVersion.Version);

    // The one lock for every instrument create on Meter (see OnceInitializer).
    internal static readonly object InstrumentLock = new();

    // Metrics are optional, so an instrument that fails to publish stays off; trace why.
    // A failing trace listener must not fail the stream call either.
    internal static void TraceInstrumentFailure(string name, Exception error)
    {
        try
        {
            Trace.TraceError($"Zerobus: metric {name} is off, creating it threw: {error}");
        }
        catch
        {
            // Ignored: nothing else can report this failure.
        }
    }
}
