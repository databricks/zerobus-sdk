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
        AssertSize(FfiStructKind.LogRecord, Marshal.SizeOf<CLogRecord>());
        AssertSize(FfiStructKind.ArrowStreamConfigurationOptions, Marshal.SizeOf<CArrowStreamConfigurationOptions>());
        AssertSize(FfiStructKind.ArrowBatchArray, Marshal.SizeOf<CArrowBatchArray>());
        AssertSize(FfiStructKind.SchemaFetchOptions, Marshal.SizeOf<CSchemaFetchOptions>());
        AssertSize(FfiStructKind.StreamStats, Marshal.SizeOf<CStreamStats>());
        AssertSize(FfiStructKind.StreamStat, Marshal.SizeOf<CStreamStat>());
    }

    [Test]
    public void StreamStat_LayoutMatchesNative()
    {
        // Offsets of CStreamStat in zerobus.h on 64-bit targets.
        Assume.That(IntPtr.Size, Is.EqualTo(8), "offsets below are for 64-bit targets");
        Assert.That(Marshal.SizeOf<CStreamStat>(), Is.EqualTo(56));
        var offsets = new (string Name, int Offset)[]
        {
            (nameof(CStreamStat.StructSize), 0),
            (nameof(CStreamStat.Kind), 8),
            (nameof(CStreamStat.Reason), 12),
            (nameof(CStreamStat.Offset), 16),
            (nameof(CStreamStat.Attempt), 24),
            (nameof(CStreamStat.Reserved0), 28),
            (nameof(CStreamStat.Records), 32),
            (nameof(CStreamStat.ApproximateWireBytes), 40),
            (nameof(CStreamStat.UncompressedBytes), 48),
        };
        foreach (var (name, offset) in offsets)
            Assert.That(Marshal.OffsetOf<CStreamStat>(name).ToInt32(), Is.EqualTo(offset), name);
    }

    [Test]
    public void StreamStat_KindAndReasonValuesMatchNative()
    {
        // CStreamStatKind_* and CReconnectReason_* in zerobus.h.
        Assert.That(FfiStreamStatKind.BatchSent, Is.EqualTo(1));
        Assert.That(FfiStreamStatKind.BatchAcked, Is.EqualTo(2));
        Assert.That(FfiStreamStatKind.Reconnected, Is.EqualTo(3));
        Assert.That(FfiReconnectReason.None, Is.EqualTo(0));
        Assert.That(FfiReconnectReason.TransientFailure, Is.EqualTo(1));
        Assert.That(FfiReconnectReason.ServerRotation, Is.EqualTo(2));
    }

    [Test]
    public void SchemaFetchOptions_LayoutMatchesNative()
    {
        Assert.That(Marshal.OffsetOf<CSchemaFetchOptions>(nameof(CSchemaFetchOptions.StructSize)).ToInt32(), Is.Zero);
        Assert.That(Marshal.OffsetOf<CSchemaFetchOptions>(nameof(CSchemaFetchOptions.TimeoutMs)).ToInt32(), Is.EqualTo(IntPtr.Size));
        Assert.That(Marshal.OffsetOf<CSchemaFetchOptions>(nameof(CSchemaFetchOptions.Reserved0)).ToInt32(), Is.EqualTo(IntPtr.Size + 4));
        Assert.That(CSchemaFetchOptions.Create(5).Reserved0, Is.Zero);
    }

    [Test]
    public void IdpToken_LayoutMatchesNative()
    {
        Assert.That(Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.StructSize)).ToInt32(), Is.Zero);
        Assert.That(Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.Token)).ToInt32(), Is.EqualTo(IntPtr.Size));
        Assert.That(Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.ErrorMessage)).ToInt32(), Is.EqualTo(2 * IntPtr.Size));
        Assert.That(Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.IsRetryable)).ToInt32(), Is.EqualTo(3 * IntPtr.Size));
        Assert.That(Marshal.OffsetOf<CIdpToken>(nameof(CIdpToken.Reserved0)).ToInt32(), Is.EqualTo(3 * IntPtr.Size + 1));
        Assert.That(Marshal.SizeOf<CIdpToken>(), Is.EqualTo(3 * IntPtr.Size + 8));
    }

    [Test]
    public void ArrowStreamConfigurationOptions_LayoutMatchesNative()
    {
        Assert.That(Marshal.SizeOf<CArrowStreamConfigurationOptions>(), Is.EqualTo(120));
        var offsets = new (string Name, int Offset)[]
        {
            (nameof(CArrowStreamConfigurationOptions.StructSize), 0),
            (nameof(CArrowStreamConfigurationOptions.MaxInflightBatches), 8),
            (nameof(CArrowStreamConfigurationOptions.Recovery), 16),
            (nameof(CArrowStreamConfigurationOptions.RecoveryTimeoutMs), 24),
            (nameof(CArrowStreamConfigurationOptions.RecoveryBackoffMs), 32),
            (nameof(CArrowStreamConfigurationOptions.RecoveryRetries), 40),
            (nameof(CArrowStreamConfigurationOptions.ServerLackOfAckTimeoutMs), 48),
            (nameof(CArrowStreamConfigurationOptions.FlushTimeoutMs), 56),
            (nameof(CArrowStreamConfigurationOptions.ConnectionTimeoutMs), 64),
            (nameof(CArrowStreamConfigurationOptions.IpcCompression), 72),
            (nameof(CArrowStreamConfigurationOptions.HasStreamPausedMaxWaitTimeMs), 76),
            (nameof(CArrowStreamConfigurationOptions.StreamPausedMaxWaitTimeMs), 80),
            (nameof(CArrowStreamConfigurationOptions.DictionaryHandling), 88),
            (nameof(CArrowStreamConfigurationOptions.Reserved0), 92),
            (nameof(CArrowStreamConfigurationOptions.HasCreateRetries), 96),
            (nameof(CArrowStreamConfigurationOptions.CreateRetries), 100),
            (nameof(CArrowStreamConfigurationOptions.StatsCallback), 104),
            (nameof(CArrowStreamConfigurationOptions.StatsUserData), 112),
        };
        foreach (var (name, offset) in offsets)
            Assert.That(Marshal.OffsetOf<CArrowStreamConfigurationOptions>(name).ToInt32(), Is.EqualTo(offset), name);
    }

    [Test]
    public void StreamStats_LayoutMatchesNative()
    {
        // Offsets of CStreamStats in zerobus.h on 64-bit targets.
        Assume.That(IntPtr.Size, Is.EqualTo(8), "offsets below are for 64-bit targets");
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.StructSize)).ToInt32(), Is.Zero);
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.RecordsInFlight)).ToInt32(), Is.EqualTo(8));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.HasLastAckedOffset)).ToInt32(), Is.EqualTo(16));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastAckedOffset)).ToInt32(), Is.EqualTo(24));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.Reconnects)).ToInt32(), Is.EqualTo(32));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.HasLastError)).ToInt32(), Is.EqualTo(40));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastErrorCode)).ToInt32(), Is.EqualTo(44));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastErrorGrpcCode)).ToInt32(), Is.EqualTo(48));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastErrorRetryable)).ToInt32(), Is.EqualTo(52));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastErrorTimestampMs)).ToInt32(), Is.EqualTo(56));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.LastErrorMessage)).ToInt32(), Is.EqualTo(64));
        Assert.That(Marshal.OffsetOf<CStreamStats>(nameof(CStreamStats.Reserved0)).ToInt32(), Is.EqualTo(72));
        Assert.That(Marshal.SizeOf<CStreamStats>(), Is.EqualTo(80));
    }

    [Test]
    public void NativeFeatures_IncludePatAuth()
    {
        Assert.That(NativeMethods.FfiFeatures() & 1ul, Is.EqualTo(1ul));
    }

    [Test]
    public void CheckAbiVersion_AcceptsExpectedAndRejectsMismatchedVersion()
    {
        Assert.DoesNotThrow(() => NativeMethods.CheckAbiVersion(NativeMethods.ExpectedFfiAbiVersion));

        var ex = Assert.Throws<ZerobusException>(
            () => NativeMethods.CheckAbiVersion(NativeMethods.ExpectedFfiAbiVersion + 1));
        Assert.That(ex!.IsRetryable, Is.False);
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.GrpcCode, Is.Null);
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
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.GrpcCode, Is.Null);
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
