namespace Databricks.Zerobus.Native;

// The provider can continue on another thread while native code waits for it.
internal sealed class NativeCallbackScope : IDisposable
{
    private sealed class CallbackState(CallbackState? parent)
    {
        internal readonly CallbackState? Parent = parent;
        internal volatile bool Active = true;
    }

    private static readonly AsyncLocal<CallbackState?> s_current = new();
    private readonly CallbackState? _previous = s_current.Value;
    private readonly CallbackState _current;

    public NativeCallbackScope()
    {
        _current = new CallbackState(_previous);
        s_current.Value = _current;
    }

    internal static bool IsActive
    {
        get
        {
            for (var state = s_current.Value; state is not null; state = state.Parent)
                if (state.Active) return true;
            return false;
        }
    }

    public void Dispose()
    {
        _current.Active = false;
        s_current.Value = _previous;
    }
}
