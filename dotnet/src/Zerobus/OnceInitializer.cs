namespace Databricks.Zerobus;

/// <summary>
/// Runs an instrument create once. Creating an instrument runs the listeners'
/// <c>InstrumentPublished</c> callbacks inline, and a callback can create a stream, which asks for
/// the instruments again on the same thread. That call gets <c>false</c> (no instruments) instead
/// of creating them again and recursing. Other threads wait for the first create.
/// </summary>
/// <remarks>
/// Initializers of one meter share a lock: a callback of one create can start the other create, so
/// two locks would deadlock when two threads start them in the opposite order. A call on a thread
/// that already holds the lock is inside a create of this or another initializer, so it gets
/// <c>false</c> too. The other create does not run nested: it keeps its done flag false, and a
/// later call creates its instruments. A nested create would trace its failures while the outer
/// create still holds the lock.
/// </remarks>
internal sealed class OnceInitializer(object? sharedLock = null)
{
    private readonly object _lock = sharedLock ?? new object();
    private volatile bool _done;

    /// <summary>Returns true when the create has run; false for a call during any create on the lock.</summary>
    internal bool Ensure(Action create)
    {
        if (_done) return true;
        if (Monitor.IsEntered(_lock)) return false;
        lock (_lock)
        {
            if (_done) return true;
            create();
            _done = true;
            return true;
        }
    }
}
