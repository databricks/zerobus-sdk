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
/// OpenTelemetry SDK, are safe.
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
}
