namespace Databricks.Zerobus;

/// <summary>Supplies request headers during creation and recovery.</summary>
/// <remarks>
/// A provider may be used concurrently for different streams. Bound the duration of
/// each call and avoid calling stream methods from this callback. Temporary failures
/// should throw a retryable <see cref="ZerobusException"/>. Never put secrets in errors.
/// </remarks>
public interface IAsyncHeadersProvider
{
    /// <summary>Returns fresh headers, observing the authentication lifetime token.</summary>
    Task<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken);
}
