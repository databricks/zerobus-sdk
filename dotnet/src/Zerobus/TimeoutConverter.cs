namespace Databricks.Zerobus;

internal static class TimeoutConverter
{
    internal static ulong ToMilliseconds(TimeSpan value, string parameterName)
    {
        if (value < TimeSpan.Zero || value.Ticks % TimeSpan.TicksPerMillisecond != 0)
            throw new ArgumentOutOfRangeException(parameterName, "Use a non-negative, whole number of milliseconds.");
        return (ulong)(value.Ticks / TimeSpan.TicksPerMillisecond);
    }

    internal static TimeSpan? FromMilliseconds(ulong? value) =>
        value is ulong milliseconds
            ? TimeSpan.FromTicks(checked((long)milliseconds * TimeSpan.TicksPerMillisecond))
            : null;
}
