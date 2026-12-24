using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class IdpTokenBridgeTests
{
    [TestCase("jwt-1")]
    [TestCase("jwt-😀")]
    public void NativeCallback_ValidToken_ReturnsUtf8Token(string token)
    {
        var result = InvokeCallback(() => token);
        try
        {
            Assert.That(Marshal.PtrToStringUTF8(result.Token), Is.EqualTo(token));
            Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.IsRetryable, Is.Zero);
        }
        finally
        {
            FreeResult(result);
        }
    }

    [Test]
    public void NativeCallback_FlowsSupplierContextAcrossAwaitAndClearsItOnFailure()
    {
        var inCallback = false;
        var result = InvokeCallback(() =>
        {
            inCallback = Task.Run(async () =>
            {
                await Task.Yield();
                return NativeCallbackScope.IsActive;
            }).GetAwaiter().GetResult();
            throw new InvalidOperationException("Test supplier failure");
        });
        try
        {
            Assert.That(inCallback, Is.True);
            Assert.That(NativeCallbackScope.IsActive, Is.False);
        }
        finally
        {
            FreeResult(result);
        }
    }

    private static IEnumerable<TestCaseData> InvalidTokens()
    {
        // Names avoid embedding a raw NUL byte in the discovered test name.
        const string noToken = "The identity-provider token supplier returned no token.";
        const string badToken = "The identity-provider token supplier returned a token that is not valid.";
        yield return new TestCaseData(null, Array.Empty<string>(), noToken).SetArgDisplayNames("null");
        yield return new TestCaseData(string.Empty, Array.Empty<string>(), noToken).SetArgDisplayNames("empty");
        yield return new TestCaseData("s3cret\0tail", new[] { "s3cret", "tail" }, badToken).SetArgDisplayNames("interior NUL");
    }

    [TestCaseSource(nameof(InvalidTokens))]
    public void NativeCallback_InvalidToken_ReturnsNonRetryableError(string? token, string[] tokenParts, string expected)
    {
        var result = InvokeCallback(() => token!);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(result.ErrorMessage, Is.Not.EqualTo(IntPtr.Zero));
            Assert.That(result.IsRetryable, Is.Zero);
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo(expected));
            foreach (var part in tokenParts)
                Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Does.Not.Contain(part));
        }
        finally
        {
            FreeResult(result);
        }
    }

    [TestCase("retryable", true, "idp down")]
    [TestCase("permanent", false, "idp down")]
    [TestCase("ordinary", true, "idp down")]
    [TestCase("nul", true, "The identity-provider token supplier failed.")]
    [TestCase("nul", false, "The identity-provider token supplier failed.")]
    [TestCase("empty", true, "The identity-provider token supplier failed.")]
    [TestCase("empty", false, "The identity-provider token supplier failed.")]
    public void NativeCallback_Exception_ReturnsErrorAndRetryFlag(string kind, bool retryable, string expectedMessage)
    {
        Exception exception = kind switch
        {
            "retryable" => new ZerobusException("idp down", true),
            "permanent" => new ZerobusException("idp down", false),
            "ordinary" => new InvalidOperationException("idp down"),
            "nul" => new ZerobusException("a\0b", retryable),
            _ => new ZerobusException("", retryable),
        };
        var result = InvokeCallback(() => throw exception);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo(expectedMessage));
            Assert.That(result.IsRetryable, Is.EqualTo(retryable ? (byte)1 : (byte)0));
        }
        finally
        {
            FreeResult(result);
        }
    }

    [TestCase(false)]
    [TestCase(true)]
    public void NativeCallback_MinimumBuffer_DoesNotWritePastCapacity(bool error)
    {
        var minimum = (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.IsRetryable)) + 1;
        var fullSize = Marshal.SizeOf<CIdpToken>();
        var output = Marshal.AllocHGlobal(fullSize + 8);
        Func<string> supplier = error ? () => throw new ZerobusException("temporary", true) : () => "jwt";
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier));
        try
        {
            for (var i = 0; i < fullSize + 8; i++) Marshal.WriteByte(output, i, i < minimum ? (byte)0 : (byte)0xa5);
            Marshal.WriteIntPtr(output, (IntPtr)minimum);
            IdpTokenBridge.NativeCallback(handle, output);
            Assert.That(Marshal.ReadIntPtr(output).ToInt64(), Is.EqualTo(minimum));
            var token = Marshal.ReadIntPtr(output, (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.Token)));
            var message = Marshal.ReadIntPtr(output, (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.ErrorMessage)));
            try
            {
                Assert.That(Marshal.PtrToStringUTF8(error ? message : token), Is.EqualTo(error ? "temporary" : "jwt"));
                Assert.That(error ? token : message, Is.EqualTo(IntPtr.Zero));
                Assert.That(Marshal.ReadByte(output, minimum - 1), Is.EqualTo(error ? 1 : 0));
                for (var i = minimum; i < fullSize + 8; i++)
                    Assert.That(Marshal.ReadByte(output, i), Is.EqualTo(0xa5), $"byte {i}");
            }
            finally
            {
                if (token != IntPtr.Zero) NativeMethods.FreeErrorMessage(token);
                if (message != IntPtr.Zero) NativeMethods.FreeErrorMessage(message);
            }
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
            Marshal.FreeHGlobal(output);
        }
    }

    [Test]
    public void NativeCallback_LargerBuffer_WritesKnownSizeAndLeavesTail()
    {
        var fullSize = Marshal.SizeOf<CIdpToken>();
        var output = Marshal.AllocHGlobal(fullSize + 8);
        Func<string> supplier = () => "jwt";
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier));
        try
        {
            for (var i = 0; i < fullSize + 8; i++) Marshal.WriteByte(output, i, i < fullSize ? (byte)0 : (byte)0xa5);
            Marshal.WriteIntPtr(output, (IntPtr)(fullSize + 8));
            IdpTokenBridge.NativeCallback(handle, output);
            Assert.That(Marshal.ReadIntPtr(output).ToInt64(), Is.EqualTo(fullSize));
            var token = Marshal.ReadIntPtr(output, (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.Token)));
            try
            {
                Assert.That(Marshal.PtrToStringUTF8(token), Is.EqualTo("jwt"));
                for (var i = fullSize; i < fullSize + 8; i++)
                    Assert.That(Marshal.ReadByte(output, i), Is.EqualTo(0xa5), $"byte {i}");
            }
            finally
            {
                if (token != IntPtr.Zero) NativeMethods.FreeErrorMessage(token);
            }
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
            Marshal.FreeHGlobal(output);
        }
    }

    [Test]
    public void NativeCallback_BelowMinimum_DoesNotCallSupplierOrWrite()
    {
        var minimum = (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.IsRetryable)) + 1;
        var fullSize = Marshal.SizeOf<CIdpToken>();
        var calls = 0;
        Func<string> supplier = () => { calls++; return "jwt"; };
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier));
        var output = Marshal.AllocHGlobal(fullSize);
        try
        {
            for (var i = 0; i < fullSize; i++) Marshal.WriteByte(output, i, 0xa5);
            Marshal.WriteIntPtr(output, (IntPtr)(minimum - 1));
            var before = new byte[fullSize];
            Marshal.Copy(output, before, 0, fullSize);
            IdpTokenBridge.NativeCallback(handle, output);
            var after = new byte[fullSize];
            Marshal.Copy(output, after, 0, fullSize);
            Assert.That(calls, Is.Zero);
            Assert.That(after, Is.EqualTo(before));
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
            Marshal.FreeHGlobal(output);
        }
    }

    [Test]
    public void NativeCallback_NullOutput_DoesNotCallSupplier()
    {
        var calls = 0;
        Func<string> supplier = () => { calls++; return "jwt"; };
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier));
        try
        {
            Assert.DoesNotThrow(() => IdpTokenBridge.NativeCallback(handle, IntPtr.Zero));
            Assert.That(calls, Is.Zero);
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
        }
    }

    [Test]
    public void NativeCallback_InvalidHandle_ReturnsNonRetryableError()
    {
        var output = AllocateOutput();
        try
        {
            IdpTokenBridge.NativeCallback(IntPtr.Zero, output);
            var result = Marshal.PtrToStructure<CIdpToken>(output);
            try
            {
                Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
                Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("The identity-provider token supplier failed."));
                Assert.That(result.IsRetryable, Is.Zero);
            }
            finally { FreeResult(result); }
        }
        finally { Marshal.FreeHGlobal(output); }
    }

    private static IntPtr AllocateOutput()
    {
        var size = Marshal.SizeOf<CIdpToken>();
        var output = Marshal.AllocHGlobal(size);
        for (var i = 0; i < size; i++) Marshal.WriteByte(output, i, 0);
        Marshal.WriteIntPtr(output, (IntPtr)size);
        return output;
    }

    // StreamAuth.Federated with an async supplier wraps it in a synchronous one. A supplier
    // exception keeps the classification of the synchronous Federated path.
    [TestCase("retryable", true)]
    [TestCase("permanent", false)]
    [TestCase("ordinary", true)]
    public void FederatedAsyncSupplier_SupplierException_ReturnsErrorAndRetryFlag(string kind, bool retryable)
    {
        Exception exception = kind switch
        {
            "retryable" => new ZerobusException("idp down", true),
            "permanent" => new ZerobusException("idp down", false),
            _ => new InvalidOperationException("idp down"),
        };
        async Task<string> Supply(CancellationToken _)
        {
            await Task.Yield();
            throw exception;
        }
        var auth = (StreamAuth.FederatedAuth)StreamAuth.Federated(Supply);
        var result = InvokeCallback(auth.IdpTokenSupplier);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("idp down"));
            Assert.That(result.IsRetryable, Is.EqualTo(retryable ? (byte)1 : (byte)0));
        }
        finally
        {
            FreeResult(result);
        }
    }

    // The lifetime token is canceled during the call; the supplier observes it, and the
    // cancellation is terminal, with the canceled message.
    [Test]
    public void FederatedAsyncSupplier_CanceledDuringCall_IsTerminal()
    {
        using var lifetime = new CancellationTokenSource();
        async Task<string> Supply(CancellationToken token)
        {
            await Task.Yield();
            lifetime.Cancel();
            token.ThrowIfCancellationRequested();
            return "unused";
        }
        var auth = (StreamAuth.FederatedAuth)StreamAuth.Federated(Supply, lifetime.Token);
        var result = InvokeCallback(auth.IdpTokenSupplier);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("The credential supplier was canceled."));
            Assert.That(result.IsRetryable, Is.Zero);
        }
        finally
        {
            FreeResult(result);
        }
    }

    // A timeout from the identity provider while the lifetime token is live is an ordinary
    // failure, so it stays retryable.
    [Test]
    public void FederatedAsyncSupplier_TaskCanceledWhileLive_IsRetryable()
    {
        using var lifetime = new CancellationTokenSource();
        async Task<string> Supply(CancellationToken _)
        {
            await Task.Yield();
            throw new TaskCanceledException("idp timed out");
        }
        var auth = (StreamAuth.FederatedAuth)StreamAuth.Federated(Supply, lifetime.Token);
        var result = InvokeCallback(auth.IdpTokenSupplier);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("idp timed out"));
            Assert.That(result.IsRetryable, Is.EqualTo((byte)1));
        }
        finally
        {
            FreeResult(result);
        }
    }

    // A null Task is the same non-retryable error as a null token, not a null reference.
    [Test]
    public void FederatedAsyncSupplier_NullTask_ReturnsNonRetryableError()
    {
        var auth = (StreamAuth.FederatedAuth)StreamAuth.Federated(_ => null!);
        var result = InvokeCallback(auth.IdpTokenSupplier);
        try
        {
            Assert.That(result.Token, Is.EqualTo(IntPtr.Zero));
            Assert.That(Marshal.PtrToStringUTF8(result.ErrorMessage), Is.EqualTo("The identity-provider token supplier returned no token."));
            Assert.That(result.IsRetryable, Is.Zero);
        }
        finally
        {
            FreeResult(result);
        }
    }

    private static CIdpToken InvokeCallback(Func<string> supplier)
    {
        var handle = IdpTokenBridge.AllocHandle(new IdpTokenBridge(supplier));
        var output = AllocateOutput();
        try
        {
            IdpTokenBridge.Callback(handle, output);
            var reserved = (int)Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.Reserved0));
            for (var i = 0; i < 7; i++) Assert.That(Marshal.ReadByte(output, reserved + i), Is.Zero);
            return Marshal.PtrToStructure<CIdpToken>(output);
        }
        finally
        {
            IdpTokenBridge.NativeFree(handle);
            Marshal.FreeHGlobal(output);
        }
    }

    private static void FreeResult(CIdpToken result)
    {
        if (result.Token != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.Token);
        if (result.ErrorMessage != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.ErrorMessage);
    }
}

#if DEBUG
[TestFixture]
[NonParallelizable]
public class IdpTokenBridgeOwnershipTests
{
    [Test]
    public void NativeFree_ReleasesHandleAndBridge()
    {
        Func<string> supplier = () => "jwt";
        var unmatched = IdpTokenBridge.UnmatchedFrees;
        var (userData, weak) = AllocBridgeHandle(supplier);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.EqualTo(1));
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.True);
        var size = Marshal.SizeOf<CIdpToken>();
        var output = Marshal.AllocHGlobal(size);
        try
        {
            Marshal.WriteIntPtr(output, (IntPtr)size);
            IdpTokenBridge.NativeCallback(userData, output);
            var result = Marshal.PtrToStructure<CIdpToken>(output);
            try
            {
                Assert.That(Marshal.PtrToStringUTF8(result.Token), Is.EqualTo("jwt"));
                Assert.That(result.ErrorMessage, Is.EqualTo(IntPtr.Zero));
                Assert.That(result.IsRetryable, Is.Zero);
            }
            finally
            {
                if (result.Token != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.Token);
                if (result.ErrorMessage != IntPtr.Zero) NativeMethods.FreeErrorMessage(result.ErrorMessage);
            }
        }
        finally
        {
            Marshal.FreeHGlobal(output);
            IdpTokenBridge.NativeFree(userData);
        }
        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();
        Assert.That(weak.IsAlive, Is.False);
        Assert.That(IdpTokenBridge.LiveHandleCount(supplier), Is.Zero);
        Assert.That(IdpTokenBridge.UnmatchedFrees, Is.EqualTo(unmatched));
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static (IntPtr userData, WeakReference weak) AllocBridgeHandle(Func<string> supplier)
    {
        var bridge = new IdpTokenBridge(supplier);
        return (IdpTokenBridge.AllocHandle(bridge), new WeakReference(bridge));
    }
}
#endif
