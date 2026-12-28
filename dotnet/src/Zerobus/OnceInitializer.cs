namespace Databricks.Zerobus;

/// <summary>
/// Runs an instrument create once. Creating an instrument runs the listeners'
/// <c>InstrumentPublished</c> callbacks inline, and a callback can create a stream, which asks for
/// the instruments again on the same thread. The lock is reentrant, so that call gets
/// <c>false</c> (no instruments) instead of creating them again and recursing. Other threads wait
/// for the first create.
/// </summary>
internal sealed class OnceInitializer
{
    private readonly object _lock = new();
    private volatile bool _done;
    private bool _running;

    /// <summary>Returns true when the create has run; false for a reentrant call during it.</summary>
    internal bool Ensure(Action create)
    {
        if (_done) return true;
        lock (_lock)
        {
            if (_done) return true;
            if (_running) return false;
            _running = true;
            try { create(); }
            finally { _running = false; }
            _done = true;
            return true;
        }
    }
}
