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
    }

    [Test]
    public void StructSize_UnknownAndNegativeKinds_ReturnZero()
    {
        Assert.That((ulong)NativeMethods.FfiStructSize(0), Is.Zero);
        Assert.That((ulong)NativeMethods.FfiStructSize(-1), Is.Zero);
        Assert.That((ulong)NativeMethods.FfiStructSize(9999), Is.Zero);
    }

    private static void AssertSize(int kind, int mirrorSize)
    {
        var nativeSize = (ulong)NativeMethods.FfiStructSize(kind);
        Assert.That(nativeSize, Is.EqualTo((ulong)mirrorSize),
            $"mirror struct for kind {kind} has size {mirrorSize}, native reports {nativeSize}");
    }
}
