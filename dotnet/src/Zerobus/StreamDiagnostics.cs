namespace Databricks.Zerobus;

internal static class StreamDiagnostics
{
    private const string Category = "Databricks.Zerobus.Stream";

    internal static void LogDisposeFailure(Exception exception)
    {
        try
        {
            var zerobus = exception as ZerobusException;
            // No factory, or a provider that throws, falls back to stderr.
            if (!Native.NativeLogBridge.TryLogError(
                    Category,
                    exception,
                    "Zerobus stream close failed during disposal. ErrorCode={ErrorCode} GrpcCode={GrpcCode}",
                    zerobus?.ErrorCode,
                    zerobus?.GrpcCode))
            {
                Console.Error.WriteLine("Zerobus stream close failed during disposal: {0}", exception);
            }
        }
        catch
        {
            // A failing stderr writer must not mask the application's exception.
        }
    }
}
