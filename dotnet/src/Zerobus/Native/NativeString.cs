using System.Runtime.CompilerServices;

namespace Databricks.Zerobus.Native;

// Inputs passed to C as NUL-terminated UTF-8 would silently lose their suffix.
internal static class NativeString
{
    internal static void Validate(string value, [CallerArgumentExpression(nameof(value))] string? parameter = null)
    {
        ArgumentNullException.ThrowIfNull(value, parameter);
        if (value.Contains('\0'))
            throw new ArgumentException("Value cannot contain a NUL character.", parameter);
    }
}
