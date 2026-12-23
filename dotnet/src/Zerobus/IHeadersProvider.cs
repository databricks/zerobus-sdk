namespace Databricks.Zerobus;

/// <summary>
/// Interface for providing custom authentication headers.
/// Implement this interface to supply custom authentication logic
/// (e.g. fetching tokens from a vault, using managed identity, etc.).
/// A <c>User-Agent</c> value returned by an <see cref="IHeadersProvider"/> is sent before the SDK value in the same header.
/// A <c>User-Agent</c> from a headers provider must be ASCII: the SDK does not check it, and the server drops a non-ASCII <c>User-Agent</c>.
/// If it holds a <c>producer/</c> token, the server uses that token, not the one set with <see cref="ZerobusSdkBuilder.ProducerId(string)"/>.
/// </summary>
/// <remarks>
/// Lifetime: the SDK owns the provider for the stream's lifetime and releases it
/// only after any in-flight <see cref="GetHeaders"/> call (including one during
/// connection recovery) has returned, so you do not need to keep your own
/// reference alive past stream creation. <see cref="GetHeaders"/> may be invoked
/// from an internal SDK worker thread, not the thread that created the stream, so
/// implementations must be safe to call from any thread.
/// <para>
/// Do not call the stream that this provider authenticates from <see cref="GetHeaders"/>.
/// A recreate or close of that stream can wait for the call to return (deadlock).
/// </para>
/// <para>
/// Errors: an exception from <see cref="GetHeaders"/> is permanent by default and
/// fails the stream. To report a temporary failure, throw a
/// <see cref="ZerobusException"/> with <c>isRetryable</c> set to <c>true</c>. The
/// first-open retries use <see cref="StreamConfigurationOptions.CreateRetries"/>, or
/// <see cref="StreamConfigurationOptions.RecoveryRetries"/> when unset and recovery is enabled.
/// Reconnect retries follow <see cref="StreamConfigurationOptions.Recovery"/> and
/// <see cref="StreamConfigurationOptions.RecoveryRetries"/>.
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
}
