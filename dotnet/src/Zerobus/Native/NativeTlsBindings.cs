using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

internal static partial class NativeMethods
{
    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_pem", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool TlsCaCertificatePem(IntPtr builder, [MarshalAs(UnmanagedType.LPUTF8Str)] string pem, ref CResult result);

    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_ca_certificate_file", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool TlsCaCertificateFile(IntPtr builder, [MarshalAs(UnmanagedType.LPUTF8Str)] string path, ref CResult result);

    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_client_identity_pem", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool TlsClientIdentityPem(IntPtr builder, [MarshalAs(UnmanagedType.LPUTF8Str)] string certificate, [MarshalAs(UnmanagedType.LPUTF8Str)] string privateKey, ref CResult result);

    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_client_identity_files", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool TlsClientIdentityFiles(IntPtr builder, [MarshalAs(UnmanagedType.LPUTF8Str)] string certificatePath, [MarshalAs(UnmanagedType.LPUTF8Str)] string privateKeyPath, ref CResult result);

    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_domain_name", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool TlsDomainName(IntPtr builder, [MarshalAs(UnmanagedType.LPUTF8Str)] string domainName, ref CResult result);

    [DllImport(LibName, EntryPoint = "zerobus_sdk_builder_tls_without_native_roots", CallingConvention = CallingConvention.Cdecl)]
    [return: MarshalAs(UnmanagedType.U1)]
    internal static extern bool WithoutNativeRoots(IntPtr builder, ref CResult result);
}
