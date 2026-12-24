using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeMethods
{
    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_pem", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool TlsCaCertificatePem(IntPtr builder, string pem, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_file", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool TlsCaCertificateFile(IntPtr builder, string path, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_client_identity_pem", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool TlsClientIdentityPem(IntPtr builder, string certificate, string privateKey, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_client_identity_files", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool TlsClientIdentityFiles(IntPtr builder, string certificatePath, string privateKeyPath, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_domain_name", StringMarshalling = StringMarshalling.Utf8)]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool TlsDomainName(IntPtr builder, string domainName, ref CResult result);

    [LibraryImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_without_native_roots")]
    [UnmanagedCallConv(CallConvs = [typeof(CallConvCdecl)])]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static partial bool WithoutNativeRoots(IntPtr builder, ref CResult result);
}
