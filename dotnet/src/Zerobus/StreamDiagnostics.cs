using System.Diagnostics;

namespace Databricks.Zerobus;

internal static class StreamDiagnostics
{
    internal static void LogDisposeFailure(Exception exception)
    {
        try
        {
            Trace.TraceError("Zerobus stream close failed during disposal: {0}", exception);
        }
        catch
        {
            // A failing trace listener must not mask the application's exception.
        }
    }
}
