using Databricks.Zerobus.Native;

namespace Databricks.Zerobus;

// Tracks that the current thread runs inside an SDK callback that the FFI
// blocking-call scope covers: the mux headers provider, the mux ack callbacks
// and the ordinary IAckCallback methods. A blocking multiplexed call or a sync
// create from such a callback would wait for the callback's own stream
// operation and deadlock, so these methods reject it before they take any
// managed lock.
internal static class MultiplexedCallbackScope
{
    [ThreadStatic] private static bool _inCallback;

    // Flows with the async flow of an async headers provider. The AsyncLocal holds a
    // small state object, not a plain bool: Scope.Dispose deactivates the state, so a
    // task the provider started that outlives the scope reads Active == false and its
    // blocking calls are not rejected. Reading an unset AsyncLocal does not allocate.
    internal sealed class ScopeState
    {
        public volatile bool Active;
    }

    private static readonly AsyncLocal<ScopeState?> _flowingState = new();

    internal static bool InCallback =>
        _inCallback || AckCallbackRegistration.InCallback || _flowingState.Value?.Active == true;

    // Restores the previous values, so a nested scope cannot clear an outer one.
    internal readonly struct Scope(bool previous, ScopeState? state, ScopeState? previousState) : IDisposable
    {
        public void Dispose()
        {
            _inCallback = previous;
            if (state is null) return;
            // Deactivate before the flow is restored, so no flow sees it active again.
            state.Active = false;
            _flowingState.Value = previousState;
        }
    }

    // Per-ack trampolines use this. It sets no AsyncLocal, so it allocates nothing.
    internal static Scope Enter()
    {
        var previous = _inCallback;
        _inCallback = true;
        return new Scope(previous, state: null, previousState: null);
    }

    // The mux headers provider uses this. The call may await, so the flag is also
    // set on the async flow. Set it before the provider is called, so the
    // continuations of GetHeadersAsync capture it.
    internal static Scope EnterFlowing()
    {
        var previous = _inCallback;
        var previousState = _flowingState.Value;
        _inCallback = true;
        var state = new ScopeState { Active = true };
        _flowingState.Value = state;
        return new Scope(previous, state, previousState);
    }

    // The same message the FFI reports with ZEROBUS_ERROR_BLOCKING_IN_ACK_CALLBACK.
    internal const string BlockingMessage =
        "Synchronous stream creates and recreates, and blocking multiplexed stream calls, cannot run inside an ack callback, the mux headers provider callback, or an async completion callback";

    internal static void ThrowIfInCallback()
    {
        if (InCallback)
            throw new ZerobusException(BlockingMessage, isRetryable: false, ZerobusErrorCode.BlockingInAckCallback, null);
    }
}
