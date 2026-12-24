using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Microsoft.Win32.SafeHandles;

namespace Databricks.Zerobus.Native;

internal sealed class ProtoSchemaHandle() : SafeHandleZeroOrMinusOneIsInvalid(ownsHandle: true)
{
    internal void Initialize(IntPtr pointer) => SetHandle(pointer);

    protected override bool ReleaseHandle()
    {
        NativeMethods.ProtoSchemaFree(handle);
        return true;
    }
}

internal static partial class NativeMethods
{
    [LibraryImport(LibName, EntryPoint = "zerobus_proto_schema_from_uc_json", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static unsafe partial IntPtr ProtoSchemaFromJson(string tableJson, CResult* result);

    [LibraryImport(LibName, EntryPoint = "zerobus_proto_schema_fetch_async", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static unsafe partial bool ProtoSchemaFetchAsync(string workspaceUrl, string tableName, string clientId,
        string clientSecret, delegate* unmanaged[Cdecl]<IntPtr, CResult*, IntPtr, void> callback,
        IntPtr userData, CResult* result);

    [LibraryImport(LibName, EntryPoint = "zerobus_proto_schema_descriptor_bytes")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial IntPtr ProtoSchemaDescriptorBytes(ProtoSchemaHandle schema, out nuint length);

    [LibraryImport(LibName, EntryPoint = "zerobus_proto_schema_encode_json", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static unsafe partial bool ProtoSchemaEncodeJson(ProtoSchemaHandle schema, string recordJson,
        out IntPtr data, out nuint length, CResult* result);

    [LibraryImport(LibName, EntryPoint = "zerobus_free_proto_bytes")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void FreeProtoBytes(IntPtr data, nuint length);

    [LibraryImport(LibName, EntryPoint = "zerobus_proto_schema_free")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    internal static partial void ProtoSchemaFree(IntPtr schema);
}

internal static partial class NativeInterop
{
    internal static unsafe IntPtr SchemaFromJson(string tableJson)
    {
        NativeMethods.EnsureFfiAbi();
        var result = CResult.Create();
        var schema = NativeMethods.ProtoSchemaFromJson(tableJson, &result);
        ThrowIfFailed(ref result);
        return schema;
    }

    internal static unsafe void FetchSchema(string workspaceUrl, string tableName, string clientId,
        string clientSecret, TaskCompletionSource<IntPtr> completion)
    {
        NativeMethods.EnsureFfiAbi();
        var result = CResult.Create();
        var owner = GCHandle.Alloc(completion);
        bool scheduled = false;
        try
        {
            scheduled = NativeMethods.ProtoSchemaFetchAsync(workspaceUrl, tableName, clientId, clientSecret,
                &CompleteSchemaFetch, GCHandle.ToIntPtr(owner), &result);
            if (!scheduled)
                throw ToException(ref result) ?? new ZerobusException("Schema fetch was not scheduled.", false);
        }
        finally
        {
            // Successful scheduling transfers ownership even if the callback ran inline.
            if (!scheduled) owner.Free();
        }
    }

    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    private static unsafe void CompleteSchemaFetch(IntPtr schema, CResult* result, IntPtr userData)
    {
        var owner = GCHandle.FromIntPtr(userData);
        var completion = (TaskCompletionSource<IntPtr>)owner.Target!;
        try
        {
            if (!result->Success)
                completion.TrySetException(ToException(result));
            else if (completion.TrySetResult(schema))
                schema = IntPtr.Zero;
        }
        catch (Exception ex) { completion.TrySetException(ex); }
        finally
        {
            owner.Free();
            // A cancelled caller no longer owns the result of a successful fetch.
            if (schema != IntPtr.Zero) NativeMethods.ProtoSchemaFree(schema);
        }
    }

    internal static unsafe byte[] EncodeProtoJson(ProtoSchemaHandle schema, string recordJson)
    {
        var result = CResult.Create();
        if (!NativeMethods.ProtoSchemaEncodeJson(schema, recordJson, out var data, out var length, &result))
            throw ToException(ref result) ?? new ZerobusException("Failed to encode protobuf record.", false);

        // Even an empty protobuf record has a native allocation to release.
        try { return new ReadOnlySpan<byte>((void*)data, checked((int)length)).ToArray(); }
        finally { NativeMethods.FreeProtoBytes(data, length); }
    }
}
