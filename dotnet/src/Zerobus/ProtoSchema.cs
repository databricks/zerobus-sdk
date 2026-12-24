using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

/// <summary>Builds a protobuf descriptor and JSON encoder from Unity Catalog table metadata.</summary>
/// <remarks>
/// Pass <see cref="DescriptorProto"/> to the protobuf stream factory. Encode and ingest rows
/// in a loop, then flush once. Concurrent encoders may share the schema. Dispose it when finished.
/// </remarks>
public sealed class ProtoSchema : IDisposable
{
    private readonly ProtoSchemaHandle _handle = new();

    private ProtoSchema() { }

    /// <summary>The serialized protobuf DescriptorProto. This managed snapshot remains valid after disposal.</summary>
    public ReadOnlyMemory<byte> DescriptorProto { get; private set; }

    /// <summary>Builds the schema from the JSON response of the Unity Catalog Get Table API.</summary>
    /// <param name="tableJson">The full Get Table response, including its columns array.</param>
    /// <exception cref="ZerobusException">The metadata is malformed or contains unsupported columns.</exception>
    public static ProtoSchema FromUnityCatalogJson(string tableJson)
    {
        Validate(tableJson);
        var schema = new ProtoSchema();
        return schema.Initialize(NativeInterop.SchemaFromJson(tableJson));
    }

    /// <summary>Fetches the schema using OAuth client credentials and a separate table read token.</summary>
    /// <remarks>
    /// Use the HTTPS workspace URL. The service principal needs USE CATALOG, USE SCHEMA and SELECT.
    /// The token request and schema request each have a 30-second timeout and run once.
    /// Cancellation stops waiting and discards a later result.
    /// </remarks>
    /// <param name="workspaceUrl">The workspace URL.</param>
    /// <param name="tableName">The fully qualified catalog.schema.table name.</param>
    /// <param name="clientId">The service principal client ID.</param>
    /// <param name="clientSecret">The service principal client secret.</param>
    /// <param name="cancellationToken">Cancels the wait for the schema.</param>
    /// <exception cref="OperationCanceledException">The caller canceled the wait.</exception>
    /// <exception cref="ZerobusException">Authentication, metadata retrieval or schema conversion failed.</exception>
    public static Task<ProtoSchema> FetchAsync(string workspaceUrl, string tableName, string clientId,
        string clientSecret, CancellationToken cancellationToken = default)
    {
        Validate(workspaceUrl);
        Validate(tableName);
        Validate(clientId);
        Validate(clientSecret);
        if (cancellationToken.IsCancellationRequested) return Task.FromCanceled<ProtoSchema>(cancellationToken);
        return FetchCoreAsync(workspaceUrl, tableName, clientId, clientSecret, cancellationToken);
    }

    private static async Task<ProtoSchema> FetchCoreAsync(string workspaceUrl, string tableName, string clientId,
        string clientSecret, CancellationToken cancellationToken)
    {
        var schema = new ProtoSchema();
        var completion = new TaskCompletionSource<IntPtr>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = cancellationToken.Register(() => completion.TrySetCanceled(cancellationToken));
        cancellationToken.ThrowIfCancellationRequested();
        NativeInterop.FetchSchema(workspaceUrl, tableName, clientId, clientSecret, completion);
        return schema.Initialize(await completion.Task.ConfigureAwait(false));
    }

    /// <summary>Encodes one JSON object as a protobuf record. Unknown properties are ignored.</summary>
    /// <remarks>Use integer days since the Unix epoch for dates and microseconds for timestamps.
    /// Use strings for decimals and large integers, base64 for binary, and JSON text for VARIANT.</remarks>
    /// <param name="recordJson">A JSON object keyed by column names.</param>
    /// <returns>Serialized protobuf bytes for one record, possibly empty.</returns>
    /// <exception cref="ZerobusException">The record is malformed or lacks a required value.</exception>
    /// <exception cref="ObjectDisposedException">The schema has been disposed.</exception>
    public byte[] EncodeJson(string recordJson)
    {
        ObjectDisposedException.ThrowIf(_handle.IsClosed, this);
        Validate(recordJson);
        return NativeInterop.EncodeProtoJson(_handle, recordJson);
    }

    /// <summary>Releases the native encoder after any in-flight calls complete.</summary>
    public void Dispose() => _handle.Dispose();

    private ProtoSchema Initialize(IntPtr pointer)
    {
        _handle.Initialize(pointer);
        try
        {
            var data = NativeMethods.ProtoSchemaDescriptorBytes(_handle, out var length);
            if (data == IntPtr.Zero || length == 0)
                throw new ZerobusException("The native schema returned no descriptor.", false);
            var descriptor = new byte[checked((int)length)];
            Marshal.Copy(data, descriptor, 0, descriptor.Length);
            DescriptorProto = descriptor;
            return this;
        }
        catch
        {
            Dispose();
            throw;
        }
    }

    private static void Validate(string input, [CallerArgumentExpression(nameof(input))] string? parameterName = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(input, parameterName);
        if (input.Contains('\0'))
            throw new ArgumentException("Value must not contain NUL.", parameterName);
    }
}
