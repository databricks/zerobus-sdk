namespace Databricks.Zerobus;

/// <summary>
/// Interface for providing custom authentication headers.
/// Implement this interface to supply custom authentication logic
/// (e.g. fetching tokens from a vault, using managed identity, etc.).
/// </summary>
/// <remarks>
/// Header names and text values cannot contain NUL characters. Binary values may contain zero bytes.
/// <para>
/// Lifetime: the SDK owns the provider for the stream's lifetime and releases it
/// only after any in-flight <see cref="GetHeaders"/> call (including one during
/// connection recovery) has returned, so you do not need to keep your own
/// reference alive past stream creation. <see cref="GetHeaders"/> may be invoked
/// from an internal SDK worker thread, not the thread that created the stream, so
/// implementations must be safe to call from any thread. A stream call can wait
/// for <see cref="GetHeaders"/>, so a provider must not call a blocking method
/// of an ordinary stream it serves, or close or dispose it: that can deadlock.
/// A synchronous stream create or blocking multiplexed call from <see cref="GetHeaders"/>
/// fails at once with the FFI's fixed, non-retryable error.
/// </para>
/// <para>
/// Errors: an exception from <see cref="GetHeaders"/> is permanent by default and
/// fails the stream. To report a temporary failure, throw a
/// <see cref="ZerobusException"/> with <c>isRetryable</c> set to <c>true</c>. The
/// SDK retries it when <see cref="StreamConfigurationOptions.Recovery"/> is enabled
/// and retry attempts remain (<see cref="StreamConfigurationOptions.RecoveryRetries"/>).
/// </para>
/// </remarks>
/// <example>
/// <code>
/// public class CustomHeadersProvider : IHeadersProvider
/// {
///     public IDictionary&lt;string, string&gt; GetHeaders()
///     {
///         return new Dictionary&lt;string, string&gt;
///         {
///             ["authorization"] = "Bearer " + GetToken(),
///             ["x-databricks-zerobus-table-name"] = "catalog.schema.table",
///         };
///     }
/// }
/// </code>
/// </example>
public interface IHeadersProvider
{
    /// <summary>
    /// Returns the headers to be used for authentication.
    /// This method is called by the SDK whenever authentication is needed.
    /// </summary>
    /// <returns>A dictionary of header key-value pairs.</returns>
    /// <exception cref="ZerobusException">
    /// With <see cref="ZerobusException.IsRetryable"/> true, a temporary failure that may be retried.
    /// </exception>
    /// <exception cref="Exception">Any other exception is a permanent failure.</exception>
    IDictionary<string, string> GetHeaders();

    /// <summary>
    /// Returns optional raw binary metadata. Use lowercase keys ending in
    /// <c>-bin</c> and supply each key in only one of the two dictionaries.
    /// </summary>
    IReadOnlyDictionary<string, ReadOnlyMemory<byte>>? GetBinaryHeaders() => null;
}
