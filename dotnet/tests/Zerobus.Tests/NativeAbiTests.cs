using System.Runtime.InteropServices;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

/// <summary>
/// Checks the marshaled size of each hand-written mirror struct against the
/// size the native library reports for it, so a StructLayout drift fails here
/// instead of corrupting the native call.
/// </summary>
[TestFixture]
public class NativeAbiTests
{
    [Test]
    public void MirrorStructSizes_MatchNativeReportedSizes()
    {
        AssertSize(FfiStructKind.Result, Marshal.SizeOf<CResult>());
        AssertSize(FfiStructKind.StreamConfigurationOptions, Marshal.SizeOf<CStreamConfigurationOptions>());
        AssertSize(FfiStructKind.Record, Marshal.SizeOf<CRecord>());
        AssertSize(FfiStructKind.RecordArray, Marshal.SizeOf<CRecordArray>());
        AssertSize(FfiStructKind.Header, Marshal.SizeOf<CHeader>());
        AssertSize(FfiStructKind.Headers, Marshal.SizeOf<CHeaders>());
        AssertSize(FfiStructKind.Token, Marshal.SizeOf<CZerobusToken>());
        AssertSize(FfiStructKind.IdpToken, Marshal.SizeOf<CIdpToken>());
        AssertSize(FfiStructKind.StreamAuth, Marshal.SizeOf<CStreamAuth>());
        AssertSize(FfiStructKind.StreamStats, Marshal.SizeOf<CStreamStats>());
    }

    [Test]
    public void StreamAuthOffsets_MatchHeader()
    {
        int pointer = IntPtr.Size;
        Assert.That(Marshal.OffsetOf<CStreamAuth>(nameof(CStreamAuth.StructSize)).ToInt32(), Is.EqualTo(0));
        Assert.That(Marshal.OffsetOf<CStreamAuth>(nameof(CStreamAuth.Kind)).ToInt32(), Is.EqualTo(pointer));
        var firstPointer = (pointer + sizeof(uint) + pointer - 1) / pointer * pointer;
        string[] fields = [nameof(CStreamAuth.HeadersCallback), nameof(CStreamAuth.UserData),
            nameof(CStreamAuth.FreeUserData), nameof(CStreamAuth.ClientId), nameof(CStreamAuth.ClientSecret),
            nameof(CStreamAuth.Token), nameof(CStreamAuth.IdpTokenCallback), nameof(CStreamAuth.CacheIdentity)];
        for (int i = 0; i < fields.Length; i++)
            Assert.That(Marshal.OffsetOf<CStreamAuth>(fields[i]).ToInt32(), Is.EqualTo(firstPointer + i * pointer), fields[i]);
        Assert.That(Marshal.SizeOf<CStreamAuth>(), Is.EqualTo(firstPointer + fields.Length * pointer));
    }

    [Test]
    public void CheckAbiVersion_AcceptsExpectedAndRejectsMismatchedVersion()
    {
        Assert.DoesNotThrow(() => NativeMethods.CheckAbiVersion(NativeMethods.ExpectedFfiAbiVersion));

        var ex = Assert.Throws<ZerobusException>(
            () => NativeMethods.CheckAbiVersion(NativeMethods.ExpectedFfiAbiVersion + 1));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain(
            $"expected ABI version {NativeMethods.ExpectedFfiAbiVersion}, found {NativeMethods.ExpectedFfiAbiVersion + 1}"));
    }

    [Test]
    public void Guard_QueriesOnceAfterConcurrentSuccess()
    {
        var calls = 0;
        var guard = new FfiAbiGuard(() =>
        {
            Interlocked.Increment(ref calls);
            return NativeMethods.ExpectedFfiAbiVersion;
        });

        Parallel.For(0, 64, _ => guard.Ensure());
        guard.Ensure();

        Assert.That(calls, Is.EqualTo(1));
    }

    [Test]
    public void Guard_RetriesMismatchesAndThrowsEachTime()
    {
        var calls = 0;
        var guard = new FfiAbiGuard(() =>
        {
            Interlocked.Increment(ref calls);
            return NativeMethods.ExpectedFfiAbiVersion + 1;
        });

        for (var i = 0; i < 2; i++)
        {
            var ex = Assert.Throws<ZerobusException>(() => guard.Ensure());
            Assert.That(ex!.IsRetryable, Is.False);
            Assert.That(ex.Message, Does.Contain(
                $"expected ABI version {NativeMethods.ExpectedFfiAbiVersion}, found {NativeMethods.ExpectedFfiAbiVersion + 1}"));
        }
        Assert.That(calls, Is.EqualTo(2));
    }

    [Test]
    public void Guard_RetriesMissingExportAndLibrary()
    {
        var calls = 0;
        var guard = new FfiAbiGuard(() =>
        {
            calls++;
            if (calls == 1)
                throw new EntryPointNotFoundException();
            if (calls == 2)
                throw new DllNotFoundException();
            return NativeMethods.ExpectedFfiAbiVersion;
        });

        var ex = Assert.Throws<ZerobusException>(() => guard.Ensure());
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.Message, Does.Contain("found a library without an ABI version"));
        Assert.Throws<DllNotFoundException>(() => guard.Ensure());
        Assert.DoesNotThrow(() => guard.Ensure());
        Assert.DoesNotThrow(() => guard.Ensure());
        Assert.That(calls, Is.EqualTo(3));
    }

    private static void AssertSize(int kind, int mirrorSize)
    {
        var nativeSize = (ulong)NativeMethods.FfiStructSize(kind);
        Assert.That(nativeSize, Is.EqualTo((ulong)mirrorSize),
            $"mirror struct for kind {kind} has size {mirrorSize}, native reports {nativeSize}");
    }
}
