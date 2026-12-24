// Bridges the managed federated token supplier to the native IdpTokenSupplierCallback.

#if DEBUG
using System.Collections.Concurrent;
#endif
using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Bridges a managed identity-provider token supplier to the native
/// <see cref="IdpTokenSupplierCallback"/> function pointer.
/// </summary>
internal sealed class IdpTokenBridge
{
    private readonly Func<string> _supplier;

#if DEBUG
    // Handles from AllocHandle not yet freed, with their supplier, and frees of
    // unknown handles; tests read them to check that each handle is freed
    // exactly once.
    private static readonly ConcurrentDictionary<IntPtr, Func<string>> LiveHandles = new();
    private static int _unmatchedFrees;

    internal static int UnmatchedFrees => Volatile.Read(ref _unmatchedFrees);

    internal static int LiveHandleCount(Func<string> supplier) =>
        LiveHandles.Values.Count(s => ReferenceEquals(s, supplier));
#endif

    // The delegates are static, so their native thunks live as long as the
    // process. The user_data handle roots only the bridge.
    internal static readonly IdpTokenSupplierCallback Callback = NativeCallback;
    internal static readonly HeadersProviderFreeCallback FreeCallback = NativeFree;

    public IdpTokenBridge(Func<string> supplier)
    {
        _supplier = supplier;
    }

    /// <summary>
    /// Adapts an asynchronous supplier to the blocking one the native callback
    /// calls. The task starts with no synchronization context, so a continuation
    /// does not post back to a context the native thread cannot run. The native
    /// thread then blocks until the task ends. GetResult rethrows the supplier's
    /// own exception, not an AggregateException, so it is classified like a sync
    /// supplier's. A null task reads as no token.
    /// </summary>
    internal static Func<string> BlockOn(Func<CancellationToken, Task<string>> supplier, CancellationToken cancellationToken) => () =>
    {
        if (cancellationToken.IsCancellationRequested)
            throw StreamAuth.CanceledCredentialError();
        try
        {
            Task<string>? pending;
            var synchronizationContext = SynchronizationContext.Current;
            try
            {
                SynchronizationContext.SetSynchronizationContext(null);
                pending = supplier(cancellationToken);
            }
            finally
            {
                SynchronizationContext.SetSynchronizationContext(synchronizationContext);
            }

            return pending is null ? null! : pending.GetAwaiter().GetResult();
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw StreamAuth.CanceledCredentialError();
        }
    };

    /// <summary>
    /// Native destroy callback. The FFI owns <paramref name="userData"/> (a
    /// <see cref="GCHandle"/> to the bridge) and invokes this exactly once,
    /// after any in-flight <see cref="NativeCallback"/> has returned. Must not
    /// throw across the native boundary.
    /// </summary>
    public static void NativeFree(IntPtr userData)
    {
        if (userData == IntPtr.Zero)
        {
            return;
        }

#if DEBUG
        if (!LiveHandles.TryRemove(userData, out _))
        {
            Interlocked.Increment(ref _unmatchedFrees);
        }
#endif

        try
        {
            var handle = GCHandle.FromIntPtr(userData);
            if (handle.IsAllocated)
            {
                handle.Free();
            }
        }
        catch
        {
            // Never let an exception unwind across the native boundary.
        }
    }

    /// <summary>
    /// Allocates the <see cref="GCHandle"/> to <paramref name="bridge"/> that a
    /// create passes to the FFI as <c>user_data</c>; <see cref="NativeFree"/>
    /// releases it.
    /// </summary>
    internal static IntPtr AllocHandle(IdpTokenBridge bridge)
    {
        var ptr = GCHandle.ToIntPtr(GCHandle.Alloc(bridge));
#if DEBUG
        LiveHandles[ptr] = bridge._supplier;
#endif
        return ptr;
    }

    /// <summary>
    /// The native callback. Fills the SDK-owned buffer by the CIdpToken size
    /// contract. Called from a native blocking thread. It catches every
    /// exception: the native side cannot handle an unwind.
    /// </summary>
    internal static unsafe void NativeCallback(IntPtr userData, IntPtr output)
    {
        if (output == IntPtr.Zero) return;

        try
        {
            var outToken = (CIdpToken*)output;
            var size = outToken->StructSize;
            // A buffer below the end of IsRetryable cannot hold a result: leave it as is.
            if (size < (nuint)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.IsRetryable)) + 1) return;
            if (size > (nuint)sizeof(CIdpToken)) size = (nuint)sizeof(CIdpToken);
            outToken->StructSize = size;

            CIdpToken result;
            try
            {
                var bridge = (IdpTokenBridge)GCHandle.FromIntPtr(userData).Target!;
                using var scope = new NativeCallbackScope();
                result = bridge.GetToken();
            }
            catch
            {
                result = Error(FallbackErrorMessage, retryable: false);
            }

            outToken->Token = result.Token;
            outToken->ErrorMessage = result.ErrorMessage;
            outToken->IsRetryable = result.IsRetryable;
            // Reserved bytes are already zeroed by the SDK.
        }
        catch
        {
            // Never let an exception unwind across the native boundary.
        }
    }

    private CIdpToken GetToken()
    {
        try
        {
            var token = _supplier();
            if (string.IsNullOrEmpty(token))
            {
                return Error("The identity-provider token supplier returned no token.", retryable: false);
            }

            var native = AllocUtf8String(token);
            return native == IntPtr.Zero
                ? Error("The identity-provider token supplier returned a token that is not valid.", retryable: false)
                : new CIdpToken { Token = native };
        }
        catch (Exception ex)
        {
            // A supplier failure is usually transient (for example, the
            // identity provider is unreachable); the supplier marks a
            // permanent one with a non-retryable ZerobusException.
            var message = ex is ZerobusException zerobus ? zerobus.RawMessage : ex.Message;
            return Error(message, ex is not ZerobusException { IsRetryable: false });
        }
    }

    private const string FallbackErrorMessage = "The identity-provider token supplier failed.";

    // An empty message would read as success to a reader that tests for null
    // only, so the message is never empty. A message that cannot be copied
    // (for example, one with a NUL) falls back to a fixed text, so the retry
    // flag is kept.
    private static CIdpToken Error(string message, bool retryable)
    {
        var native = string.IsNullOrEmpty(message) ? IntPtr.Zero : AllocUtf8String(message);
        if (native == IntPtr.Zero)
        {
            native = AllocUtf8String(FallbackErrorMessage);
        }

        return native == IntPtr.Zero
            ? default
            : new CIdpToken { ErrorMessage = native, IsRetryable = retryable ? (byte)1 : (byte)0 };
    }

    // Returns NULL if the allocation fails or the text has an interior NUL.
    private static unsafe IntPtr AllocUtf8String(string s)
    {
        try
        {
            var utf8 = Encoding.UTF8.GetBytes(s);
            fixed (byte* ptr = utf8)
            {
                return NativeMethods.AllocCString(ptr, (nuint)utf8.Length);
            }
        }
        catch
        {
            return IntPtr.Zero;
        }
    }
}
