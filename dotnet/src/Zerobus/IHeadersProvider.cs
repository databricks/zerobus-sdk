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
/// only after any in-flight <see cref="GetHeaders"/> or <see cref="GetHeadersAsync"/>
/// call (including one during connection recovery) has returned, so you do not need
/// to keep your own reference alive past stream creation. The SDK may invoke these
/// methods from an internal native thread, not the thread that created the stream,
/// so implementations must be safe to call from any thread. Calls for one stream never
/// overlap, but a provider shared by several streams can get concurrent calls. A call
/// from a failed create can still be running when a later create calls the same
/// provider, so calls can overlap; make the provider safe for concurrent calls. The
/// SDK cannot interrupt a call, so one that does not return blocks later header
/// fetches for that stream and delays the provider's release; put a timeout inside
/// <see cref="GetHeaders"/> or <see cref="GetHeadersAsync"/>. A call can still be running
/// after a failed create returns; state it uses must stay valid until it returns.
/// <para>
/// While a recreate opens a replacement for the stream that this provider authenticates,
/// the provider may close or dispose that source stream, but keep it until the recreate
/// returns if you may need to retry; a retry can write some records twice.
/// Arrow streams are an exception: an Arrow recreate holds the source until the replacement
/// opens, and the open waits for this call, so do not call an Arrow source stream from here.
/// At other times, do not call that stream from
/// <see cref="GetHeaders"/> or <see cref="GetHeadersAsync"/>: a close can wait for a
/// running Flush that is waiting for this call to return.
/// For a multiplexed stream, do not call that stream from <see cref="GetHeaders"/> or
/// <see cref="GetHeadersAsync"/> either. The SDK checks this while its headers provider
/// runs, including after an <c>await</c> in it:
/// every blocking multiplexed call from it fails at once with a non-retryable
/// <see cref="ZerobusException"/> (<see cref="ZerobusErrorCode.BlockingInAckCallback"/>) —
/// the sync creates, ingest, batch ingest, <c>WaitForMessageId</c>, <c>Flush</c>,
/// <c>Close</c>, <c>GetUnackedRecords</c> and <c>Dispose</c>. A rejected Dispose
/// leaves the stream open. From an ordinary <see cref="IAckCallback"/> method, the same
/// calls except Dispose fail with <see cref="ZerobusErrorCode.BlockingInAckCallback"/>
/// from the native library; do not call Dispose there. The SDK does not check a
/// federated token supplier, but the same calls block there and must not be made.
/// Call Close or Flush outside callbacks.
/// </para>
/// <para>
/// Blocking: while <see cref="GetHeaders"/> or <see cref="GetHeadersAsync"/> runs, it
/// holds one of the SDK's blocking-pool threads, not a native runtime worker, so a slow
/// fetch does not delay other streams. It still delays later header fetches for the
/// same stream.
/// </para>
/// <para>
/// Errors: an exception from <see cref="GetHeaders"/> or <see cref="GetHeadersAsync"/>
/// is permanent by default and fails the stream. To report a temporary failure, throw a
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
    /// The default <see cref="GetHeadersAsync"/> calls this method, so the SDK calls it
    /// unless <see cref="GetHeadersAsync"/> is overridden.
    /// </summary>
    /// <returns>A dictionary of header key-value pairs.</returns>
    /// <remarks>
    /// A key that ends in lowercase <c>-bin</c> carries binary gRPC metadata. Its value
    /// must be the bytes in standard base64, for example from
    /// <see cref="Convert.ToBase64String(byte[])"/>; padding is optional. The SDK sends
    /// the decoded bytes. A value that is not valid base64 fails with a non-retryable
    /// <see cref="ZerobusException"/> with <see cref="ZerobusErrorCode.InvalidArgument"/>.
    /// Write a <c>-bin</c> key in lowercase; a key that ends in <c>-Bin</c> or <c>-BIN</c>
    /// also fails with <see cref="ZerobusErrorCode.InvalidArgument"/>.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// With <see cref="ZerobusException.IsRetryable"/> true, a temporary failure that may be retried.
    /// </exception>
    /// <exception cref="Exception">Any other exception is a permanent failure.</exception>
    IDictionary<string, string> GetHeaders();

    /// <summary>
    /// Asynchronous form of <see cref="GetHeaders"/>. The SDK calls this method, not
    /// <see cref="GetHeaders"/>, when authentication is needed, and an SDK blocking-pool
    /// thread waits for the returned value either way: the native callback is synchronous
    /// and blocks until the headers are ready. Implement this method to await I/O.
    /// The SDK currently passes <see cref="CancellationToken.None"/>, so bound your own
    /// wait, for example with a timeout on each request. A timeout is a permanent failure
    /// unless you rethrow it as a retryable <see cref="ZerobusException"/>.
    /// </summary>
    /// <param name="cancellationToken">
    /// A token for the implementation to observe. The SDK currently passes <see cref="CancellationToken.None"/>.
    /// </param>
    /// <returns>A value task that completes with the headers to use.</returns>
    /// <remarks>
    /// The default implementation returns the result of <see cref="GetHeaders"/> as a
    /// completed value task, so a provider that implements only <see cref="GetHeaders"/>
    /// needs no change. An exception from this method, or from the task it returns, is
    /// handled as one from <see cref="GetHeaders"/>: see its errors section. The same
    /// <c>-bin</c> base64 rule as for <see cref="GetHeaders"/> applies to the returned headers.
    /// </remarks>
    /// <exception cref="ZerobusException">
    /// With <see cref="ZerobusException.IsRetryable"/> true, a temporary failure that may be retried.
    /// </exception>
    /// <exception cref="Exception">Any other exception is a permanent failure.</exception>
    ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        => new(GetHeaders());
}
