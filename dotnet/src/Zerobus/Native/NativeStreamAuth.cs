using System.Runtime.InteropServices;

namespace Databricks.Zerobus.Native;

// Owns temporary strings and any provider handle until the FFI accepts the struct.
internal sealed class NativeStreamAuth : IDisposable
{
    internal CStreamAuth Value;
    private GCHandle _providerHandle;

    private NativeStreamAuth() { }

    internal static NativeStreamAuth Create(StreamAuth auth)
    {
        ArgumentNullException.ThrowIfNull(auth);
        var native = new NativeStreamAuth();
        try
        {
            native.Value.StructSize = (nuint)Marshal.SizeOf<CStreamAuth>();
            switch (auth)
            {
                case StreamAuth.OAuthCredentials oauth:
                    native.Value.Kind = CStreamAuthKind.OAuth;
                    native.Value.ClientId = Marshal.StringToCoTaskMemUTF8(oauth.ClientId);
                    native.Value.ClientSecret = Marshal.StringToCoTaskMemUTF8(oauth.ClientSecret);
                    break;
                case StreamAuth.HeadersProviderAuth headers:
                    var bridge = new HeadersProviderBridge(headers.Provider);
                    native.Value.Kind = CStreamAuthKind.HeadersProvider;
                    native.Value.HeadersCallback = Marshal.GetFunctionPointerForDelegate(bridge.Callback);
                    native.Value.FreeUserData = Marshal.GetFunctionPointerForDelegate(bridge.FreeCallback);
                    native._providerHandle = GCHandle.Alloc(bridge);
                    native.Value.UserData = GCHandle.ToIntPtr(native._providerHandle);
                    break;
                default:
                    throw new ArgumentException("Unsupported stream authentication", nameof(auth));
            }
            return native;
        }
        catch
        {
            native.Dispose();
            throw;
        }
    }

    // The exact struct size and zeroed trailing fields ensure the FFI accepts ownership.
    internal void TransferOwnership() => _providerHandle = default;

    public void Dispose()
    {
        if (_providerHandle.IsAllocated) _providerHandle.Free();
        Marshal.FreeCoTaskMem(Value.ClientId);
        Marshal.ZeroFreeCoTaskMemUTF8(Value.ClientSecret);
        Value.ClientId = IntPtr.Zero;
        Value.ClientSecret = IntPtr.Zero;
    }
}
