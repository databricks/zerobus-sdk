using System.Diagnostics;

namespace Databricks.Zerobus;

/// <summary>
/// The meter of the <c>System.Diagnostics.Metrics</c> instruments that the SDK publishes (Beta).
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// <para>
/// Only Arrow Flight streams report these metrics. A stream reports them only if a
/// listener for <see cref="MeterName"/> is enabled when the stream is created. Add the
/// meter before you create the stream. A recreated stream reports metrics only if its source
/// stream did; the listener state at recreate time has no effect. See the README "Metrics" section.
/// </para>
/// <para>
/// A listener's measurement callback runs inline on an SDK IO thread. Return from it at once, and
/// do not call SDK methods from it. Do not hold a lock that the callback needs while you dispose a
/// stream, because the last free waits for running callbacks. Aggregating listeners, such as the
/// OpenTelemetry SDK, are safe. Do not hold a lock that your <c>InstrumentPublished</c> callback
/// needs while you create an Arrow stream: the first create runs that callback, and other creates
/// wait for it. An Arrow stream that the callback creates during that first create reports no
/// counters.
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
