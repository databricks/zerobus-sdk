using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

[StructLayout(LayoutKind.Sequential)]
internal unsafe struct CIdpToken
{
    public nuint StructSize;
    public IntPtr Token;
    public IntPtr ErrorMessage;
    public byte IsRetryable;
    public fixed byte Reserved[7];
}

internal static unsafe class FederatedTokenBridge
{
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void Free(IntPtr userData) => HeadersProviderBridge.NativeFree(userData);

    // The FFI supplies a zeroed output buffer and owns both strings. No .NET
    // exception or identity-provider error text may escape this boundary.
    [UnmanagedCallersOnly(CallConvs = [typeof(CallConvCdecl)])]
    internal static void GetToken(IntPtr userData, CIdpToken* output)
    {
        if (output == null || output->StructSize < (nuint)(3 * IntPtr.Size + 1)) return;
        if (output->StructSize > (nuint)sizeof(CIdpToken)) output->StructSize = (nuint)sizeof(CIdpToken);

        try
        {
            var auth = (StreamAuth.FederatedAuth)GCHandle.FromIntPtr(userData).Target!;
            var token = auth.SupplyToken();
            if (string.IsNullOrWhiteSpace(token) || token.Contains('\0'))
            {
                output->ErrorMessage = HeadersProviderBridge.AllocUtf8String("The identity provider returned an invalid token.");
                return;
            }
            output->Token = HeadersProviderBridge.AllocUtf8String(token);
        }
        catch (Exception error)
        {
            output->IsRetryable = error is ZerobusException { IsRetryable: true } ? (byte)1 : (byte)0;
            try
            {
                output->ErrorMessage = HeadersProviderBridge.AllocUtf8String("The identity provider failed to supply a token.");
            }
            catch
            {
                // With both pointers null the core reports a permanent callback failure.
            }
        }
    }
}
