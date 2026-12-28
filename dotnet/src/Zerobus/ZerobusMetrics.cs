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
/// </remarks>
public static class ZerobusMetrics
{
    /// <summary>
    /// (Beta) The meter name. Pass it to <c>MeterListener.InstrumentPublished</c> filtering or to
    /// <c>MeterProviderBuilder.AddMeter</c>.
    /// </summary>
    public const string MeterName = "Databricks.Zerobus";
}
