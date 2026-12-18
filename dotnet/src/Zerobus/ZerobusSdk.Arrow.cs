using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

public sealed partial class ZerobusSdk
{
    /// <summary>Creates an Arrow Flight stream with the table schema and authentication.</summary>
    /// <param name="tableName">Fully qualified destination table name.</param>
    /// <param name="schema">A schema-only Arrow IPC stream.</param>
    /// <param name="auth">Stream authentication. Arrow Flight does not support personal access tokens.</param>
    /// <param name="options">Optional Arrow stream configuration.</param>
    /// <returns>A stream ready for IPC batch ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument or table property is null.</exception>
    /// <exception cref="ArgumentException">The table name or configuration is invalid.</exception>
    /// <exception cref="ZerobusException">The native create fails.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    public ZerobusArrowStream CreateArrowStream(string tableName, ReadOnlyMemory<byte> schema, StreamAuth auth,
        ArrowStreamConfigurationOptions? options = null)
    {
        ValidateArrowArguments(tableName, schema, auth);
        var nativeOptions = (options ?? ArrowStreamConfigurationOptions.Default).ToNative();
        var stream = new ZerobusArrowStream();
        var sdk = AcquireCreate();
        try
        {
            stream.Initialize(NativeInterop.SdkCreateArrowStream(sdk, tableName, schema.Span, auth, ref nativeOptions));
            return stream;
        }
        finally { ReleaseCreate(); }
    }

    /// <summary>Creates an Arrow Flight stream asynchronously.</summary>
    /// <param name="tableName">Fully qualified destination table name.</param>
    /// <param name="schema">A schema-only Arrow IPC stream.</param>
    /// <param name="auth">Stream authentication. Arrow Flight does not support personal access tokens.</param>
    /// <param name="options">Optional Arrow stream configuration.</param>
    /// <param name="cancellationToken">Cancels the request before submission.</param>
    /// <returns>A task yielding a stream ready for IPC batch ingestion.</returns>
    /// <exception cref="ArgumentNullException">A required argument or table property is null.</exception>
    /// <exception cref="ArgumentException">The table name or configuration is invalid.</exception>
    /// <exception cref="ZerobusException">The native create fails.</exception>
    /// <exception cref="ObjectDisposedException">The SDK has been disposed.</exception>
    public async Task<ZerobusArrowStream> CreateArrowStreamAsync(string tableName, ReadOnlyMemory<byte> schema, StreamAuth auth,
        ArrowStreamConfigurationOptions? options = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ValidateArrowArguments(tableName, schema, auth);
        var nativeOptions = (options ?? ArrowStreamConfigurationOptions.Default).ToNative();
        var stream = new ZerobusArrowStream();
        var sdk = AcquireCreate();
        try
        {
            stream.Initialize(await NativeInterop.SdkCreateArrowStreamAsync(sdk, tableName,
                schema, auth, nativeOptions).ConfigureAwait(false));
            return stream;
        }
        finally { ReleaseCreate(); }
    }

    /// <summary>Recreates a closed or failed Arrow stream, replaying its unacknowledged batches.</summary>
    /// <param name="stream">The closed source stream.</param>
    /// <returns>The replacement stream; dispose both streams when finished.</returns>
    /// <remarks>Recreation leaves the source intact. Recreate each failed source once to avoid
    /// replaying the same batches twice. Unacknowledged buffers are shared. Foreign C Data owners shared by
    /// them are released when the last sharing stream is disposed.</remarks>
    /// <exception cref="ArgumentNullException">The source is null.</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source has been disposed.</exception>
    /// <exception cref="ZerobusException">The source is still active or recreation fails.</exception>
    public ZerobusArrowStream RecreateArrowStream(ZerobusArrowStream stream)
    {
        ArgumentNullException.ThrowIfNull(stream);
        return RecreateArrowStreamCore(stream);
    }

    internal ZerobusArrowStream RecreateArrowStreamCore(ZerobusArrowStream stream,
        Action<ZerobusArrowStream, IntPtr>? transfer = null, Action<IntPtr>? free = null)
    {
        var replacement = new ZerobusArrowStream();
        var sdk = AcquireCreate();
        try
        {
            var ptr = stream.WithRecreateLock(source => NativeInterop.SdkRecreateArrowStream(sdk, source));
            return AdoptArrowStream(replacement, ptr, transfer, free);
        }
        finally { ReleaseCreate(); }
    }

    /// <summary>Asynchronously recreates a closed or failed Arrow stream and replays its unacknowledged batches.</summary>
    /// <param name="stream">The closed source stream.</param>
    /// <param name="cancellationToken">Cancels the request before submission.</param>
    /// <returns>The replacement stream; dispose both streams when finished.</returns>
    /// <remarks>Recreation leaves the source intact. Recreate each failed source once to avoid
    /// replaying the same batches twice. Unacknowledged buffers are shared. Foreign C Data owners shared by
    /// them are released when the last sharing stream is disposed.</remarks>
    /// <exception cref="ArgumentNullException">The source is null.</exception>
    /// <exception cref="ObjectDisposedException">The SDK or source has been disposed.</exception>
    /// <exception cref="ZerobusException">The source is still active or recreation fails.</exception>
    public async Task<ZerobusArrowStream> RecreateArrowStreamAsync(ZerobusArrowStream stream,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        ArgumentNullException.ThrowIfNull(stream);
        var replacement = new ZerobusArrowStream();
        var sdk = AcquireCreate();
        try
        {
            var ptr = await stream.WithRecreateLockAsync(source => NativeInterop.SdkRecreateArrowStreamAsync(sdk, source))
                .ConfigureAwait(false);
            return AdoptArrowStream(replacement, ptr);
        }
        finally { ReleaseCreate(); }
    }

    private static ZerobusArrowStream AdoptArrowStream(ZerobusArrowStream replacement, IntPtr ptr,
        Action<ZerobusArrowStream, IntPtr>? transfer = null, Action<IntPtr>? free = null)
    {
        try
        {
            if (transfer is null) replacement.Initialize(ptr); else transfer(replacement, ptr);
            return replacement;
        }
        catch
        {
            replacement.Detach(ptr);
            if (free is null) NativeInterop.ArrowFree(ptr); else free(ptr);
            throw;
        }
    }

    private static void ValidateArrowArguments(string tableName, ReadOnlyMemory<byte> schema, StreamAuth auth)
    {
        ArgumentNullException.ThrowIfNull(auth);
        ArgumentException.ThrowIfNullOrWhiteSpace(tableName);
        if (tableName.Contains('\0'))
            throw new ArgumentException("Table name must not contain NUL.", nameof(tableName));
        if (schema.IsEmpty)
            throw new ArgumentException("A schema-only Arrow IPC stream is required.", nameof(schema));
    }
}
