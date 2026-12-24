namespace Databricks.Zerobus;

/// <summary>Supplies request headers during creation and recovery.</summary>
/// <remarks>
/// Header names and text values cannot contain NUL characters. Binary values may contain zero bytes.
/// A provider may be used concurrently for different streams. Bound the duration of
/// each call and avoid calling stream methods from this callback. Temporary failures
/// should throw a retryable <see cref="ZerobusException"/>. Never put secrets in errors.
/// </remarks>
public interface IAsyncHeadersProvider
{
    /// <summary>Returns fresh headers, observing the authentication lifetime token.</summary>
    Task<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken);

    /// <summary>Returns optional raw binary metadata under lowercase keys ending in <c>-bin</c>.</summary>
    Task<IReadOnlyDictionary<string, ReadOnlyMemory<byte>>?> GetBinaryHeadersAsync(CancellationToken cancellationToken) =>
        Task.FromResult<IReadOnlyDictionary<string, ReadOnlyMemory<byte>>?>(null);
}
