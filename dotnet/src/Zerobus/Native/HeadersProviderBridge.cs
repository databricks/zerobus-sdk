// Bridges the managed IHeadersProvider interface to the native callback expected by Rust.
// This is the .NET equivalent of the goGetHeaders / cHeadersCallback pattern in ffi.go.

#if DEBUG
using System.Collections.Concurrent;
#endif
using System.Runtime.InteropServices;
using System.Text;

namespace Databricks.Zerobus.Native;

/// <summary>
/// Bridges a managed <see cref="IHeadersProvider"/> to the native
/// <see cref="HeadersProviderCallback"/> function pointer.
/// </summary>
internal sealed class HeadersProviderBridge
{
    private readonly IHeadersProvider _provider;
    private static readonly nuint HeadersMinSize =
        (nuint)Marshal.OffsetOf<CHeaders>(nameof(CHeaders.ErrorMessage)) + (nuint)IntPtr.Size;

#if DEBUG
    // Handles from AllocHandle not yet freed, with their provider, and frees of
    // unknown handles; tests read them to check that each handle is freed
    // exactly once.
    private static readonly ConcurrentDictionary<IntPtr, IHeadersProvider> LiveHandles = new();
    private static int _unmatchedFrees;

    internal static int UnmatchedFrees => Volatile.Read(ref _unmatchedFrees);

    internal static int LiveHandleCount(IHeadersProvider provider) =>
        LiveHandles.Values.Count(p => ReferenceEquals(p, provider));
#endif

    // Delegate instances are held here so their native thunks stay alive exactly
    // as long as this bridge does. On the ownership-transfer (sync) path the
    // bridge is rooted only by the GCHandle handed to the FFI, so rooting the
    // delegates through the bridge keeps both callbacks valid until the FFI
    // releases that handle via NativeFree.
    public HeadersProviderCallback Callback { get; }
    public HeadersProviderFreeCallback FreeCallback { get; }

    public HeadersProviderBridge(IHeadersProvider provider)
    {
        _provider = provider;
        Callback = NativeCallback;
        FreeCallback = NativeFree;
    }

    /// <summary>
    /// Native destroy callback matching <see cref="HeadersProviderFreeCallback"/>.
    /// The FFI owns <paramref name="userData"/> (a <see cref="GCHandle"/> to the
    /// bridge) and invokes this exactly once — after any in-flight
    /// <see cref="NativeCallback"/> has returned — so freeing the handle here
    /// cannot race a live callback. This is what closes the recovery-vs-teardown
    /// use-after-free; it is the .NET equivalent of goFreeHeadersProvider /
    /// zerobus_cpp_headers_free. Must not throw across the native boundary.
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
    internal static IntPtr AllocHandle(HeadersProviderBridge bridge)
    {
        var ptr = GCHandle.ToIntPtr(GCHandle.Alloc(bridge));
#if DEBUG
        LiveHandles[ptr] = bridge._provider;
#endif
        return ptr;
    }

    /// <summary>
    /// The native callback that can be passed as a function pointer to Rust.
    /// Called from native code on an internal blocking thread. The callback blocks
    /// that thread until the provider's <see cref="IHeadersProvider.GetHeadersAsync"/>
    /// completes.
    /// </summary>
    public unsafe void NativeCallback(IntPtr userData, IntPtr output)
    {
        if (output == IntPtr.Zero) return;
        var outHeaders = (CHeaders*)output;
        nuint size = outHeaders->StructSize;
        if (size < (nuint)sizeof(nuint)) return;
        if (size > (nuint)sizeof(CHeaders)) size = (nuint)sizeof(CHeaders);
        outHeaders->StructSize = size;
        // The original fields are required; later fields may be absent.
        if (size < HeadersMinSize) return;
        var result = BuildHeaders();
        outHeaders->Headers = result.Headers;
        outHeaders->Count = result.Count;
        outHeaders->ErrorMessage = result.ErrorMessage;
    }

    private unsafe CHeaders BuildHeaders()
    {
        var result = new CHeaders { StructSize = (nuint)sizeof(CHeaders) };
        IntPtr arrayPtr = IntPtr.Zero;
        nuint arrayCount = 0;
        int filledCount = 0;

        try
        {
            // Snapshot first: the provider may return a live dictionary that changes
            // during conversion. The array is sized and filled from this snapshot only.
            // Enumerate instead of ToArray(): ToArray() reads Count and then copies, so a
            // ConcurrentDictionary that changes between the two gives null keys or throws.
            var headers = new List<KeyValuePair<string, string>>();
            // The native thread blocks here until the provider finishes, for sync and
            // async providers alike. A completed ValueTask (the default GetHeadersAsync)
            // is read without allocating a Task. GetResult rethrows the provider's own
            // exception, not an AggregateException, so the catch below reports it as before.
            var source = WaitForProvider(() => _provider.GetHeadersAsync());
            if (source != null)
            {
                foreach (var header in source)
                {
                    headers.Add(header);
                }
            }

            var binary = WaitForProvider(() => _provider.GetBinaryHeadersAsync());
            if (binary != null && binary.Count > 0)
            {
                // gRPC normalizes header names, so compare across maps without case.
                var textKeys = new HashSet<string>(headers.Select(header => header.Key), StringComparer.OrdinalIgnoreCase);
                var binaryKeys = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                foreach (var (key, value) in binary)
                {
                    if (!IsBinaryKey(key))
                    {
                        throw new ArgumentException($"Invalid binary header key '{DisplayKey(key)}': expected a valid metadata key ending in lowercase -bin");
                    }
                    if (textKeys.Contains(key))
                    {
                        throw new ArgumentException($"Header '{key}' is present in both text and binary headers");
                    }
                    if (!binaryKeys.Add(key))
                    {
                        throw new ArgumentException($"Header '{key}' is returned more than once");
                    }
                    headers.Add(new(key, Convert.ToBase64String(value.Span)));
                }
            }

            if (headers.Count == 0)
            {
                result.Headers = IntPtr.Zero;
                result.Count = 0;
                result.ErrorMessage = IntPtr.Zero;
                return result;
            }

            // Allocate via Rust FFI so allocation/free always happen on the same heap.
            arrayCount = (nuint)headers.Count;
            arrayPtr = NativeMethods.AllocHeaderArray(arrayCount);
            if (arrayPtr == IntPtr.Zero)
            {
                throw new OutOfMemoryException("Failed to allocate headers array");
            }

            var headerArray = (CHeader*)arrayPtr;
            foreach (var (key, value) in headers)
            {
                var cKey = AllocUtf8String(key);
                if (cKey == IntPtr.Zero)
                {
                    throw new OutOfMemoryException("Failed to allocate header key string");
                }

                // Store the key before allocating the value, so a value failure frees it.
                headerArray[filledCount] = new CHeader
                {
                    Key = cKey,
                    Value = IntPtr.Zero,
                };
                filledCount++;

                var cValue = AllocUtf8String(value);
                if (cValue == IntPtr.Zero)
                {
                    throw new OutOfMemoryException("Failed to allocate header value string");
                }

                headerArray[filledCount - 1].Value = cValue;
            }

            result.Headers = arrayPtr;
            result.Count = arrayCount;
            result.ErrorMessage = IntPtr.Zero;
            arrayPtr = IntPtr.Zero;
            arrayCount = 0;
        }
        catch (Exception ex)
        {
            if (arrayPtr != IntPtr.Zero)
            {
                // Free only the slots that hold a key, not the entire allocated count.
                // A slot whose value failed keeps a null value, which the native free skips.
                var partial = new CHeaders
                {
                    StructSize = (nuint)sizeof(CHeaders),
                    Headers = arrayPtr,
                    Count = (nuint)filledCount,
                    ErrorMessage = IntPtr.Zero,
                };
                NativeMethods.FreeHeaders(ref partial);
            }

            result.Headers = IntPtr.Zero;
            result.Count = 0;
            result.ErrorMessage = AllocErrorMessage(ex);
        }

        return result;
    }

    private static T WaitForProvider<T>(Func<ValueTask<T>> getHeaders)
    {
        ValueTask<T> pending;
        var synchronizationContext = SynchronizationContext.Current;
        try
        {
            SynchronizationContext.SetSynchronizationContext(null);
            pending = getHeaders();
        }
        finally
        {
            SynchronizationContext.SetSynchronizationContext(synchronizationContext);
        }

        return pending.IsCompleted
            ? pending.GetAwaiter().GetResult()
            : pending.AsTask().GetAwaiter().GetResult();
    }

    // The core tests the suffix before tonic normalizes the rest of the name.
    private static bool IsBinaryKey(string? key)
    {
        if (key is null || key.Length > 65535 || !key.EndsWith("-bin", StringComparison.Ordinal)) return false;
        foreach (char c in key)
        {
            if (c is >= 'a' and <= 'z' or >= 'A' and <= 'Z' or >= '0' and <= '9' ||
                "!#$%&'*+-.^_`|~".Contains(c)) continue;
            return false;
        }
        return true;
    }

    private static string DisplayKey(string? key) => (key ?? "<null>").Replace("\0", "\\0");

    // A non-null message always signals an error: a NULL ErrorMessage means success.
    private static unsafe IntPtr AllocErrorMessage(Exception ex)
    {
        if (ex is ZerobusException { IsRetryable: true } retryable)
        {
            // A null message is still a temporary failure: send empty bytes.
            var temporary = AllocRetryableUtf8String(retryable.RawMessage ?? string.Empty);
            if (temporary != IntPtr.Zero)
            {
                return temporary;
            }
        }

        var message = AllocUtf8String(ex.Message);
        return message != IntPtr.Zero ? message : NativeMethods.AllocCString(null, 0);
    }

    // Returns NULL if the helper is missing (older native library) or the call throws.
    private static unsafe IntPtr AllocRetryableUtf8String(string s)
    {
        try
        {
            var utf8 = Encoding.UTF8.GetBytes(s);
            fixed (byte* ptr = utf8)
            {
                return NativeMethods.AllocRetryableErrorMessage(ptr, (nuint)utf8.Length);
            }
        }
        catch
        {
            return IntPtr.Zero;
        }
    }

    private static unsafe IntPtr AllocUtf8String(string s)
    {
        var byteCount = Encoding.UTF8.GetByteCount(s);
        if (byteCount == 0)
        {
            return NativeMethods.AllocCString(null, 0);
        }

        var utf8 = Encoding.UTF8.GetBytes(s);
        fixed (byte* ptr = utf8)
        {
            return NativeMethods.AllocCString(ptr, (nuint)utf8.Length);
        }
    }
}
