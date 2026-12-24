using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Text;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

// Verifies the .NET side of the headers-provider ownership transfer: the free
// callback (NativeFree) releases the GCHandle it is handed, and tolerates null.
// This is the mechanism that closes the recovery-vs-teardown use-after-free —
// the FFI now owns the provider handle and releases it via NativeFree after any
// in-flight GetHeaders returns, instead of the stream freeing it on dispose.
// The live race itself is driven from the Rust core (the supervisor holds the
// provider Arc across the callback). The NativeFree tests are pure-managed; the
// snapshot test and the error-path tests below call the native lib, because the
// bridge allocates its error messages and header arrays through the Rust FFI
// (like NativeInteropTests).
[TestFixture]
public class HeadersProviderBridgeTests
{
    private sealed class MapProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            new Dictionary<string, string>();
    }

    [Test]
    public void NativeFree_ReleasesHandle()
    {
        // The GCHandle is the only strong root keeping the bridge alive, mirroring
        // ownership transfer to the FFI. After NativeFree releases that root the
        // bridge must become collectable.
        //
        // Note: we cannot assert on `handle.IsAllocated` here — GCHandle is a
        // struct wrapping an IntPtr, so NativeFree frees the runtime handle via
        // its own reconstructed copy (GCHandle.FromIntPtr) and cannot zero this
        // local's field. A WeakReference observes the actual release instead.
        var (userData, weak) = AllocBridgeHandle();

        HeadersProviderBridge.NativeFree(userData);

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        Assert.That(weak.IsAlive, Is.False,
            "NativeFree must free the GCHandle so the bridge can be collected");
    }

    // Separate non-inlined method so the bridge has no lingering local/JIT root
    // on the caller's frame once it returns.
    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (IntPtr userData, WeakReference weak) AllocBridgeHandle()
    {
        var bridge = new HeadersProviderBridge(new MapProvider());
        return (HeadersProviderBridge.AllocHandle(bridge), new WeakReference(bridge));
    }

    [Test]
    public void NativeFree_NullUserData_IsNoOp()
    {
        // Freeing IntPtr.Zero must not throw (mirrors delete nullptr / nil guard).
        Assert.DoesNotThrow(() => HeadersProviderBridge.NativeFree(IntPtr.Zero));
    }

    private sealed class ContextCapturingProvider : IHeadersProvider
    {
        public SynchronizationContext? CapturedContext { get; private set; }

        public IDictionary<string, string> GetHeaders() => throw new NotSupportedException();

        public ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            CapturedContext = SynchronizationContext.Current;
            return ValueTask.FromResult<IDictionary<string, string>>(new Dictionary<string, string>());
        }
    }

    [Test]
    public unsafe void NativeCallback_ClearsAndRestoresSynchronizationContext()
    {
        var provider = new ContextCapturingProvider();
        var bridge = new HeadersProviderBridge(provider);
        var previousContext = SynchronizationContext.Current;
        var callerContext = new SynchronizationContext();
        SynchronizationContext.SetSynchronizationContext(callerContext);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(bridge);

            Assert.That(provider.CapturedContext, Is.Null);
            Assert.That(SynchronizationContext.Current, Is.SameAs(callerContext));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
            SynchronizationContext.SetSynchronizationContext(previousContext);
        }
    }

    // Shrinks in both read paths the bridge could take: enumeration, and the
    // Count + CopyTo pair that Enumerable.ToArray() uses. A revert to ToArray()
    // must see the same shrink as the enumerating snapshot.
    private sealed class ShrinkingHeaders : Dictionary<string, string>, ICollection<KeyValuePair<string, string>>,
        IEnumerable<KeyValuePair<string, string>>
    {
        IEnumerator<KeyValuePair<string, string>> IEnumerable<KeyValuePair<string, string>>.GetEnumerator()
        {
            Remove("second");
            return base.GetEnumerator();
        }

        void ICollection<KeyValuePair<string, string>>.CopyTo(KeyValuePair<string, string>[] array, int arrayIndex)
        {
            Remove("second");
            // The base ICollection.CopyTo is an explicit implementation and cannot
            // be called from here, so copy the shrunk contents with its enumerator.
            var index = arrayIndex;
            var enumerator = base.GetEnumerator();
            while (enumerator.MoveNext())
            {
                array[index++] = enumerator.Current;
            }
        }
    }

    private sealed class ShrinkingProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new ShrinkingHeaders
        {
            ["first"] = "one",
            ["second"] = "two",
        };
    }

    [Test]
    public unsafe void NativeCallback_SnapshotsHeadersBeforeSizingNativeArray()
    {
        // ShrinkingHeaders drops "second" on enumeration and on CopyTo, so sizing
        // from Count before reading the entries leaves a stale or empty slot.
        IDictionary<string, string> live = new ShrinkingHeaders { ["first"] = "one", ["second"] = "two" };
        Assert.That(live.Count, Is.EqualTo(2));
        var enumerated = 0;
        foreach (var _ in live) enumerated++;
        Assert.That(enumerated, Is.EqualTo(1), "enumeration must shrink the dictionary");
        ICollection<KeyValuePair<string, string>> copied = new ShrinkingHeaders { ["first"] = "one", ["second"] = "two" };
        copied.CopyTo(new KeyValuePair<string, string>[2], 0);
        Assert.That(copied.Count, Is.EqualTo(1), "CopyTo must shrink the dictionary");

        var bridge = new HeadersProviderBridge(new ShrinkingProvider());
        var result = InvokeCallback(bridge);
        try
        {
            Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.Count, Is.EqualTo((nuint)1), "snapshot must not size from the stale Count");
            Assert.That(result.Headers, Is.Not.EqualTo(IntPtr.Zero));
            var headers = (CHeader*)result.Headers;
            Assert.That(Marshal.PtrToStringUTF8(headers[0].Key), Is.EqualTo("first"));
            Assert.That(Marshal.PtrToStringUTF8(headers[0].Value), Is.EqualTo("one"));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    private sealed class FixedProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            new Dictionary<string, string> { ["X-Custom"] = "v1" };
    }

    [Test]
    public unsafe void NativeCallback_LargerStructSize_FillsKnownFieldsAndLeavesTailZero()
    {
        // A newer core passes a larger struct_size. The bridge clamps it to
        // sizeof(CHeaders), fills its own fields, and must not write past them.
        var bridge = new HeadersProviderBridge(new FixedProvider());
        var size = sizeof(CHeaders) + 16;
        var buffer = (byte*)NativeMemory.AllocZeroed((nuint)size);
        var result = default(CHeaders);
        try
        {
            ((CHeaders*)buffer)->StructSize = (nuint)size;
            bridge.NativeCallback(IntPtr.Zero, (IntPtr)buffer);

            result = *(CHeaders*)buffer;
            Assert.That(result.StructSize, Is.EqualTo((nuint)sizeof(CHeaders)));
            Assert.That(result.Count, Is.EqualTo((nuint)1));
            Assert.That(result.Headers, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));

            var tail = new byte[16];
            Marshal.Copy((IntPtr)(buffer + sizeof(CHeaders)), tail, 0, tail.Length);
            Assert.That(tail, Is.All.EqualTo((byte)0));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
            NativeMemory.Free(buffer);
        }
    }

    [Test]
    public unsafe void NativeCallback_StructSizeBeforeErrorMessage_LeavesFieldsUntouched()
    {
        // A struct_size that ends before ErrorMessage is reported back as-is and
        // the fields stay as the caller left them.
        var bridge = new HeadersProviderBridge(new FixedProvider());
        var size = (nuint)Marshal.OffsetOf<CHeaders>(nameof(CHeaders.ErrorMessage));
        var result = new CHeaders { StructSize = size };
        bridge.NativeCallback(IntPtr.Zero, (IntPtr)(&result));

        Assert.That(result.StructSize, Is.EqualTo(size));
        Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
        Assert.That(result.Count, Is.EqualTo((nuint)0));
        Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
    }

    // --- Error paths ---

    // A retryable ZerobusException must reach the core as a temporary error: the
    // bridge builds the message with zerobus_alloc_retryable_error_message, which
    // prefixes a private marker the core strips and reports as retryable. Any
    // other exception (and a non-retryable ZerobusException) stays permanent.
    // The expected text is built with the same helper on the same UTF-8 bytes,
    // so equality pins both the marker and the payload.

    private sealed class ThrowingProvider : IHeadersProvider
    {
        private readonly Exception _exception;

        public ThrowingProvider(Exception exception) => _exception = exception;

        public IDictionary<string, string> GetHeaders() => throw _exception;
    }

    private static unsafe CHeaders InvokeCallback(HeadersProviderBridge bridge)
    {
        var result = new CHeaders { StructSize = (nuint)sizeof(CHeaders) };
        bridge.NativeCallback(IntPtr.Zero, (IntPtr)(&result));
        return result;
    }

    private static CHeaders InvokeCallback(Exception exception)
    {
        var bridge = new HeadersProviderBridge(new ThrowingProvider(exception));
        return InvokeCallback(bridge);
    }

    // Returns (not frees) the helper's output for the message's UTF-8 bytes.
    // Free it with NativeMethods.FreeErrorMessage.
    private static unsafe IntPtr ExpectedRetryableMessage(string message)
    {
        var utf8 = Encoding.UTF8.GetBytes(message);
        fixed (byte* data = utf8)
        {
            return NativeMethods.AllocRetryableErrorMessage(data, (nuint)utf8.Length);
        }
    }

    private static IEnumerable<TestCaseData> RetryableMessages()
    {
        // Names avoid embedding a raw NUL byte in the discovered test name.
        yield return new TestCaseData("boom")
            .SetArgDisplayNames("boom");
        yield return new TestCaseData(string.Empty)
            .SetArgDisplayNames("empty");
        yield return new TestCaseData("a\0b")
            .SetArgDisplayNames("interior NUL");
        yield return new TestCaseData("é😀")
            .SetArgDisplayNames("non-ASCII");
    }

    [TestCaseSource(nameof(RetryableMessages))]
    public void NativeCallback_RetryableZerobusException_MarksMessageAsTemporary(string message)
    {
        var expected = ExpectedRetryableMessage(message);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new ZerobusException(message, isRetryable: true));

            Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.Count, Is.EqualTo((nuint)0));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));

            var text = Marshal.PtrToStringUTF8(result.ErrorMessage);
            // Equal to the helper output for the same bytes, not the plain
            // "ZerobusException (retryable): ..." fallback.
            Assert.That(text, Is.EqualTo(Marshal.PtrToStringUTF8(expected)));
            Assert.That(text, Is.Not.EqualTo(message));
            // The helper replaces interior NUL bytes with spaces.
            Assert.That(text, Does.EndWith(message.Replace('\0', ' ')));
            Assert.That(text, Is.Not.Empty);
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
            NativeMethods.FreeErrorMessage(expected);
        }
    }

    [Test]
    public void NativeCallback_NonRetryableZerobusException_ReturnsPlainMessage()
    {
        var exception = new ZerobusException("boom", isRetryable: false);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(exception);

            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            // Exact equality with Message proves the text carries no marker.
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage),
                Is.EqualTo(exception.Message));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage),
                Is.EqualTo("ZerobusException: boom"));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    [Test]
    public void NativeCallback_OtherException_ReturnsPlainMessage()
    {
        var exception = new InvalidOperationException("boom");
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(exception);

            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            // Exact equality with Message proves the text carries no marker.
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage),
                Is.EqualTo(exception.Message));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    [Test]
    public void NativeCallback_InteriorNulInPlainMessage_ReturnsEmptyFallback()
    {
        // zerobus_alloc_cstring returns NULL on an interior NUL, so the bridge
        // falls back to an empty message: a NULL ErrorMessage would mean success.
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new InvalidOperationException("a\0b"));

            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.Empty);
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    [Test]
    public void NativeCallback_NullMessageRetryableException_StaysTemporary()
    {
        var expected = ExpectedRetryableMessage(string.Empty);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new ZerobusException(null!, isRetryable: true));

            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            var text = Marshal.PtrToStringUTF8(result.ErrorMessage);
            // The bridge sends empty bytes to the helper, so the error stays
            // marked rather than falling back to the plain permanent message.
            Assert.That(text, Is.EqualTo(Marshal.PtrToStringUTF8(expected)));
            Assert.That(text, Is.Not.Empty);
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
            NativeMethods.FreeErrorMessage(expected);
        }
    }

    // Completes after a yield, so the bridge takes the pending (AsTask) path.
    private sealed class DelayedAsyncProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            await Task.Delay(50, cancellationToken);
            return new Dictionary<string, string> { ["authorization"] = "Bearer async" };
        }
    }

    private sealed class DelayedThrowingAsyncProvider : IHeadersProvider
    {
        private readonly Exception _exception;

        public DelayedThrowingAsyncProvider(Exception exception) => _exception = exception;

        public IDictionary<string, string> GetHeaders() =>
            throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            throw _exception;
        }
    }

    [Test]
    public void NativeCallback_AsyncProvider_BlocksUntilHeadersReady()
    {
        var bridge = new HeadersProviderBridge(new DelayedAsyncProvider());
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(bridge);

            Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.Count, Is.EqualTo((nuint)1));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void NativeCallback_AsyncException_ReturnsSameMessageAsSync(bool retryable)
    {
        var exception = retryable
            ? new ZerobusException("boom", isRetryable: true)
            : (Exception)new InvalidOperationException("boom");
        var syncResult = default(CHeaders);
        var asyncResult = default(CHeaders);
        try
        {
            syncResult = InvokeCallback(exception);
            asyncResult = InvokeCallback(new HeadersProviderBridge(new DelayedThrowingAsyncProvider(exception)));

            Assert.That(asyncResult.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(asyncResult.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(asyncResult.ErrorMessage),
                Is.EqualTo(Marshal.PtrToStringUTF8(syncResult.ErrorMessage)));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref syncResult);
            NativeMethods.FreeHeaders(ref asyncResult);
        }
    }

    private sealed class ThrowingAsyncHeadersProvider(Exception exception) : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            throw exception;
        }
    }

    // The token given to StreamAuth.Headers is canceled during the call; the provider observes
    // it, and the cancellation is terminal with the canceled message.
    private sealed class CancelingHeadersProvider(CancellationTokenSource lifetime) : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() =>
            throw new InvalidOperationException("GetHeaders must not be called when GetHeadersAsync is overridden.");

        public async ValueTask<IDictionary<string, string>> GetHeadersAsync(CancellationToken cancellationToken = default)
        {
            await Task.Yield();
            lifetime.Cancel();
            cancellationToken.ThrowIfCancellationRequested();
            return new Dictionary<string, string>();
        }
    }

    private sealed class CountingHeadersProvider : IHeadersProvider
    {
        public int Calls;

        public IDictionary<string, string> GetHeaders()
        {
            Interlocked.Increment(ref Calls);
            return new Dictionary<string, string>();
        }
    }

    [Test]
    public void Headers_CanceledBeforeCall_IsTerminalAndProviderIsNotCalled()
    {
        using var lifetime = new CancellationTokenSource();
        lifetime.Cancel();
        var provider = new CountingHeadersProvider();
        var auth = (StreamAuth.HeadersProviderAuth)StreamAuth.Headers(provider, lifetime.Token);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new HeadersProviderBridge(auth.Provider, auth.CancellationToken));

            Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Contain("The credential supplier was canceled."));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Not.Contain("retryable"));
            Assert.That(provider.Calls, Is.Zero);
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    [Test]
    public void Headers_CanceledDuringCall_IsTerminal()
    {
        using var lifetime = new CancellationTokenSource();
        var auth = (StreamAuth.HeadersProviderAuth)StreamAuth.Headers(new CancelingHeadersProvider(lifetime), lifetime.Token);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new HeadersProviderBridge(auth.Provider, auth.CancellationToken));

            Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Contain("The credential supplier was canceled."));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Not.Contain("retryable"));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    // An OperationCanceledException from the provider while the token is live keeps the
    // permanent classification of any other exception.
    [Test]
    public void Headers_CancellationWhileLive_KeepsPermanentClassification()
    {
        using var lifetime = new CancellationTokenSource();
        var auth = (StreamAuth.HeadersProviderAuth)StreamAuth.Headers(
            new ThrowingAsyncHeadersProvider(new OperationCanceledException("provider timed out")), lifetime.Token);
        var result = default(CHeaders);
        try
        {
            result = InvokeCallback(new HeadersProviderBridge(auth.Provider, auth.CancellationToken));

            Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("provider timed out"));
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
        }
    }

    // StreamAuth.Headers adapts the provider to the synchronous bridge. Its exceptions
    // keep the retry classification of IHeadersProvider: a retryable ZerobusException is
    // marked temporary, any other exception is a plain permanent message.
    [TestCase(true)]
    [TestCase(false)]
    public void Headers_ProviderException_SetsNativeRetryFlag(bool retryable)
    {
        var exception = retryable
            ? new ZerobusException("boom", isRetryable: true)
            : (Exception)new InvalidOperationException("boom");
        var auth = (StreamAuth.HeadersProviderAuth)StreamAuth.Headers(new ThrowingAsyncHeadersProvider(exception));
        var result = default(CHeaders);
        var expected = IntPtr.Zero;
        try
        {
            result = InvokeCallback(new HeadersProviderBridge(auth.Provider));

            Assert.That(result.Headers, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            var text = Marshal.PtrToStringUTF8(result.ErrorMessage);
            if (retryable)
            {
                expected = ExpectedRetryableMessage("boom");
                Assert.That(text, Is.EqualTo(Marshal.PtrToStringUTF8(expected)));
            }
            else
            {
                Assert.That(text, Is.EqualTo("boom"));
            }
        }
        finally
        {
            NativeMethods.FreeHeaders(ref result);
            if (expected != IntPtr.Zero) NativeMethods.FreeErrorMessage(expected);
        }
    }
}
