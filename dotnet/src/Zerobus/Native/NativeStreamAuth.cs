namespace Databricks.Zerobus.Native;

/// <summary>Owns marshalled authentication until an FFI create accepts its callback data.</summary>
internal sealed class NativeStreamAuth : IDisposable
{
    internal CStreamAuth Value;
    private bool _transferred;

    private NativeStreamAuth(StreamAuth auth)
    {
        NativeInterop.CheckStreamAuthSize();
        Value = NativeInterop.ToNativeStreamAuth(auth);
    }

    internal static NativeStreamAuth Create(StreamAuth auth) => new(auth);
    internal void TransferOwnership() => _transferred = true;

    public void Dispose()
    {
        if (!_transferred) NativeInterop.FreeUserDataBeforeEntry(in Value);
        NativeInterop.FreeStreamAuthStrings(in Value);
        Value = default;
    }
}
