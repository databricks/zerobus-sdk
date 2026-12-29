using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using Databricks.Zerobus;
using Databricks.Zerobus.Native;
using NUnit.Framework;

namespace Databricks.Zerobus.Tests;

[TestFixture]
public class NativeInteropTests
{
    [TestCase(null, false, 0U)]
    [TestCase(0U, true, 0U)]
    [TestCase(3U, true, 3U)]
    [TestCase(uint.MaxValue, true, uint.MaxValue)]
    public void ConvertConfig_CreateRetries_PreservesPresence(uint? retries, bool hasValue, uint value)
    {
        var native = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default with { CreateRetries = retries });
        Assert.That(native.HasCreateRetries, Is.EqualTo(hasValue));
        Assert.That(native.CreateRetries, Is.EqualTo(value));
    }

    [Test]
    public void ConvertConfig_CreateRetries_UsesTimeSpanOptionsAndRecordCopies()
    {
        var options = StreamConfigurationOptions.Default with
        {
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromSeconds(3),
            RecoveryBackoff = TimeSpan.FromMilliseconds(250),
            CreateRetries = 2,
        };
#pragma warning disable ZEROBUS0001 // Copy the options record with a legacy record type.
        var native = NativeInterop.ConvertConfig(options with { RecordType = RecordType.Json });
#pragma warning restore ZEROBUS0001
        Assert.That(native.Recovery, Is.False);
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(3000UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(250UL));
        Assert.That(native.HasCreateRetries, Is.True);
        Assert.That(native.CreateRetries, Is.EqualTo(2U));
    }

    [Test]
    public void ConvertConfig_NullOptions_LeavesCreateRetriesUnset()
    {
        Assert.That(NativeInterop.ConvertConfig(null).HasCreateRetries, Is.False);
        Assert.That(NativeInterop.ConvertConfig(new StreamConfigurationOptions()).HasCreateRetries, Is.False);
    }

    [Test]
    public void CStreamConfigurationOptions_LayoutMatches64BitCAbi()
    {
        if (IntPtr.Size != 8)
            Assert.Ignore("Offsets are for 64-bit C ABI");

        Assert.That(Marshal.SizeOf<CStreamConfigurationOptions>(), Is.EqualTo(168));
        var offsets = new (string Name, int Offset)[]
        {
            (nameof(CStreamConfigurationOptions.StructSize), 0),
            (nameof(CStreamConfigurationOptions.MaxInflightRequests), 8),
            (nameof(CStreamConfigurationOptions.Recovery), 16),
            (nameof(CStreamConfigurationOptions.RecoveryTimeoutMs), 24),
            (nameof(CStreamConfigurationOptions.RecoveryBackoffMs), 32),
            (nameof(CStreamConfigurationOptions.RecoveryRetries), 40),
            (nameof(CStreamConfigurationOptions.ServerLackOfAckTimeoutMs), 48),
            (nameof(CStreamConfigurationOptions.FlushTimeoutMs), 56),
            (nameof(CStreamConfigurationOptions.RecordType), 64),
            (nameof(CStreamConfigurationOptions.StreamPausedMaxWaitTimeMs), 72),
            (nameof(CStreamConfigurationOptions.HasStreamPausedMaxWaitTimeMs), 80),
            (nameof(CStreamConfigurationOptions.CallbackMaxWaitTimeMs), 88),
            (nameof(CStreamConfigurationOptions.HasCallbackMaxWaitTimeMs), 96),
            (nameof(CStreamConfigurationOptions.AckOnAck), 104),
            (nameof(CStreamConfigurationOptions.AckOnError), 112),
            (nameof(CStreamConfigurationOptions.AckUserData), 120),
            (nameof(CStreamConfigurationOptions.HasMaxIngestPayloadBytes), 128),
            (nameof(CStreamConfigurationOptions.MaxIngestPayloadBytes), 136),
            (nameof(CStreamConfigurationOptions.HasOffsetIdSeed), 144),
            (nameof(CStreamConfigurationOptions.OffsetIdSeed), 152),
            (nameof(CStreamConfigurationOptions.HasCreateRetries), 160),
            (nameof(CStreamConfigurationOptions.CreateRetries), 164),
        };
        foreach (var (name, offset) in offsets)
            Assert.That(Marshal.OffsetOf<CStreamConfigurationOptions>(name).ToInt32(), Is.EqualTo(offset), name);
    }

    [Test]
    public void ConvertConfig_CustomOptions_AppliesValues()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 42,
            Recovery = false,
            RecoveryTimeout = TimeSpan.FromMilliseconds(100),
            RecoveryBackoff = TimeSpan.FromMilliseconds(200),
            RecoveryRetries = 3,
            ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(1000),
            FlushTimeout = TimeSpan.FromMilliseconds(2000),
#pragma warning disable ZEROBUS0001 // Verify legacy record type conversion.
            RecordType = RecordType.Json,
#pragma warning restore ZEROBUS0001
            StreamPausedMaxWaitTime = TimeSpan.FromMilliseconds(500),
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamConfigurationOptions>()));
        Assert.That(native.MaxInflightRequests, Is.EqualTo(42UL));
        Assert.That(native.Recovery, Is.False);
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(100UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(200UL));
        Assert.That(native.RecoveryRetries, Is.EqualTo(3U));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(1000UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(2000UL));
        Assert.That(native.RecordType, Is.EqualTo((int)RecordType.Json));
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.EqualTo(500UL));
        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.True);
    }

#pragma warning disable ZEROBUS0002 // Verify the deprecated millisecond aliases.
    [Test]
    public void ConvertConfig_MillisecondAliases_PassMilliseconds()
    {
        var options = new StreamConfigurationOptions
        {
            RecoveryTimeoutMs = 100,
            RecoveryBackoffMs = 200,
            ServerLackOfAckTimeoutMs = 1_000,
            FlushTimeoutMs = 2_000,
            StreamPausedMaxWaitTimeMs = 0,
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(100UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(200UL));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(1_000UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(2_000UL));
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.EqualTo(0UL));
        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.True);
    }
#pragma warning restore ZEROBUS0002

    [Test]
    public void ConvertConfig_NullOptions_SetsStructSizeToNativeStructSize()
    {
        var native = NativeInterop.ConvertConfig(null);

        Assert.That(native.StructSize, Is.EqualTo((nuint)Marshal.SizeOf<CStreamConfigurationOptions>()));
    }

    [Test]
    public void ConvertConfig_AvroRecordType_MapsToNativeAvroCode()
    {
#pragma warning disable ZEROBUS0001 // Verify the legacy record type mapping.
        var options = StreamConfigurationOptions.Default with { RecordType = RecordType.Avro };
#pragma warning restore ZEROBUS0001
        Assert.That(NativeInterop.ConvertConfig(options).RecordType, Is.EqualTo(4));
    }

    [Test]
    public void ConvertConfig_NullStreamPausedWait_SetsFlagToFalse()
    {
        var options = StreamConfigurationOptions.Default;

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.False);
    }

    [Test]
    public void ConvertConfig_ExplicitZeroValues_ArePreserved()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = 0,
            RecoveryTimeout = TimeSpan.FromMilliseconds(0),
            RecoveryBackoff = TimeSpan.FromMilliseconds(0),
            RecoveryRetries = 0,
            ServerLackOfAckTimeout = TimeSpan.FromMilliseconds(0),
            FlushTimeout = TimeSpan.FromMilliseconds(0),
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.MaxInflightRequests, Is.EqualTo(0UL));
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(0UL));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(0UL));
        Assert.That(native.RecoveryRetries, Is.EqualTo(0U));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(0UL));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(0UL));
    }

    [TestCase(0L, 0UL)]
    [TestCase(1L, 0UL)]
    [TestCase(9999L, 0UL)]
    [TestCase(10000L, 1UL)]
    [TestCase(19999L, 1UL)]
    [TestCase(long.MaxValue, 922337203685477UL)]
    public void ConvertConfig_Durations_TruncateToWholeMilliseconds(long ticks, ulong milliseconds)
    {
        var duration = TimeSpan.FromTicks(ticks);
        var options = StreamConfigurationOptions.Default with
        {
            RecoveryTimeout = duration,
            RecoveryBackoff = duration,
            ServerLackOfAckTimeout = duration,
            FlushTimeout = duration,
            StreamPausedMaxWaitTime = duration,
        };

        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(milliseconds));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(milliseconds));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(milliseconds));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(milliseconds));
        Assert.That(native.StreamPausedMaxWaitTimeMs, Is.EqualTo(milliseconds));
        Assert.That(native.HasStreamPausedMaxWaitTimeMs, Is.True);
    }

    [Test]
    public void ConvertConfig_NullNumericValues_FallBackToDefaults()
    {
        var options = StreamConfigurationOptions.Default with
        {
            MaxInflightRequests = null,
            RecoveryTimeout = null,
            RecoveryBackoff = null,
            RecoveryRetries = null,
            ServerLackOfAckTimeout = null,
            FlushTimeout = null,
        };

        var nativeDefaults = NativeInterop.DefaultConfig();
        var native = NativeInterop.ConvertConfig(options);

        Assert.That(native.MaxInflightRequests, Is.EqualTo(nativeDefaults.MaxInflightRequests));
        Assert.That(native.RecoveryTimeoutMs, Is.EqualTo(nativeDefaults.RecoveryTimeoutMs));
        Assert.That(native.RecoveryBackoffMs, Is.EqualTo(nativeDefaults.RecoveryBackoffMs));
        Assert.That(native.RecoveryRetries, Is.EqualTo(nativeDefaults.RecoveryRetries));
        Assert.That(native.ServerLackOfAckTimeoutMs, Is.EqualTo(nativeDefaults.ServerLackOfAckTimeoutMs));
        Assert.That(native.FlushTimeoutMs, Is.EqualTo(nativeDefaults.FlushTimeoutMs));
    }

    [Test]
    public void ConvertConfig_DefaultManagedOptions_MatchNativeDefaults()
    {
        var nativeDefaults = NativeInterop.DefaultConfig();
        var converted = NativeInterop.ConvertConfig(StreamConfigurationOptions.Default);

        Assert.That(converted.MaxInflightRequests, Is.EqualTo(nativeDefaults.MaxInflightRequests));
        Assert.That(converted.Recovery, Is.EqualTo(nativeDefaults.Recovery));
        Assert.That(converted.RecoveryTimeoutMs, Is.EqualTo(nativeDefaults.RecoveryTimeoutMs));
        Assert.That(converted.RecoveryBackoffMs, Is.EqualTo(nativeDefaults.RecoveryBackoffMs));
        Assert.That(converted.RecoveryRetries, Is.EqualTo(nativeDefaults.RecoveryRetries));
        Assert.That(converted.ServerLackOfAckTimeoutMs, Is.EqualTo(nativeDefaults.ServerLackOfAckTimeoutMs));
        Assert.That(converted.FlushTimeoutMs, Is.EqualTo(nativeDefaults.FlushTimeoutMs));
        Assert.That(converted.RecordType, Is.EqualTo(nativeDefaults.RecordType));
        Assert.That(converted.HasStreamPausedMaxWaitTimeMs, Is.EqualTo(nativeDefaults.HasStreamPausedMaxWaitTimeMs));
        Assert.That(converted.StreamPausedMaxWaitTimeMs, Is.EqualTo(nativeDefaults.StreamPausedMaxWaitTimeMs));
        Assert.That(converted.StructSize, Is.EqualTo(nativeDefaults.StructSize));
        Assert.That(converted.CallbackMaxWaitTimeMs, Is.EqualTo(nativeDefaults.CallbackMaxWaitTimeMs));
        Assert.That(converted.HasCallbackMaxWaitTimeMs, Is.EqualTo(nativeDefaults.HasCallbackMaxWaitTimeMs));
        Assert.That(converted.AckOnAck, Is.EqualTo(nativeDefaults.AckOnAck));
        Assert.That(converted.AckOnError, Is.EqualTo(nativeDefaults.AckOnError));
        Assert.That(converted.AckUserData, Is.EqualTo(nativeDefaults.AckUserData));
        Assert.That(converted.HasMaxIngestPayloadBytes, Is.EqualTo(nativeDefaults.HasMaxIngestPayloadBytes));
        Assert.That(converted.MaxIngestPayloadBytes, Is.EqualTo(nativeDefaults.MaxIngestPayloadBytes));
        // These were the managed default values before the TimeSpan migration.
        Assert.That(converted.MaxInflightRequests, Is.EqualTo(1_000_000UL));
        Assert.That(converted.RecoveryTimeoutMs, Is.EqualTo(15_000UL));
        Assert.That(converted.RecoveryBackoffMs, Is.EqualTo(2_000UL));
        Assert.That(converted.RecoveryRetries, Is.EqualTo(4U));
        Assert.That(converted.ServerLackOfAckTimeoutMs, Is.EqualTo(60_000UL));
        Assert.That(converted.FlushTimeoutMs, Is.EqualTo(300_000UL));
        Assert.That(converted.HasStreamPausedMaxWaitTimeMs, Is.False);
        Assert.That(converted.StreamPausedMaxWaitTimeMs, Is.Zero);
    }

    [Test]
    public void ToException_SuccessResult_ReturnsNull()
    {
        var result = new CResult { Success = true, ErrorMessage = IntPtr.Zero, IsRetryable = false };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Null);
    }

    [Test]
    public void ToException_FailureWithNullMessage_ReturnsUnknownError()
    {
        var result = new CResult { Success = false, ErrorMessage = IntPtr.Zero, IsRetryable = false };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.RawMessage, Is.EqualTo("unknown error"));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [Test]
    public void ToException_RetryableFailure_SetsIsRetryable()
    {
        var result = new CResult { Success = false, ErrorMessage = IntPtr.Zero, IsRetryable = true };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex, Is.Not.Null);
        Assert.That(ex!.IsRetryable, Is.True);
    }
    [TestCase(1, ZerobusErrorCode.ChannelCreation)]
    [TestCase(2, ZerobusErrorCode.CreateStream)]
    [TestCase(3, ZerobusErrorCode.TlsConnection)]
    [TestCase(4, ZerobusErrorCode.InvalidZerobusEndpoint)]
    [TestCase(5, ZerobusErrorCode.InvalidTableName)]
    [TestCase(6, ZerobusErrorCode.InvalidUcEndpoint)]
    [TestCase(7, ZerobusErrorCode.InvalidUcToken)]
    [TestCase(8, ZerobusErrorCode.StreamClosed)]
    [TestCase(9, ZerobusErrorCode.InvalidArgument)]
    [TestCase(10, ZerobusErrorCode.InvalidSchema)]
    [TestCase(11, ZerobusErrorCode.UnexpectedStreamResponse)]
    [TestCase(12, ZerobusErrorCode.InvalidState)]
    [TestCase(13, ZerobusErrorCode.ConnectionTimeout)]
    [TestCase(14, ZerobusErrorCode.TokenFetch)]
    [TestCase(15, ZerobusErrorCode.TokenTemporarilyUnavailable)]
    [TestCase(16, ZerobusErrorCode.SchemaFetch)]
    [TestCase(17, ZerobusErrorCode.UnaryIngest)]
    [TestCase(18, ZerobusErrorCode.InvalidPointer)]
    [TestCase(19, ZerobusErrorCode.Panic)]
    [TestCase(20, ZerobusErrorCode.ConcurrentHeadersCallback)]
    [TestCase(21, ZerobusErrorCode.BlockingInAckCallback)]
    [TestCase(22, ZerobusErrorCode.Unknown)]
    [TestCase(-1, ZerobusErrorCode.Unknown)]
    [TestCase(23, ZerobusErrorCode.Unknown)]
    [TestCase(int.MaxValue, ZerobusErrorCode.Unknown)]
    public void ToException_MapsNativeErrorCode(int nativeCode, ZerobusErrorCode expected)
    {
        if (nativeCode is >= 1 and <= 22)
            Assert.That((int)expected, Is.EqualTo(nativeCode));
        var result = new CResult { ErrorCode = nativeCode, GrpcCode = 7 };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex!.ErrorCode, Is.EqualTo(expected));
        Assert.That(ex.GrpcCode, Is.EqualTo(7));
        Assert.That(ex.RawMessage, Is.EqualTo("unknown error"));
        Assert.That(ex.Message, Is.EqualTo("ZerobusException: unknown error"));
    }

    [Test]
    public void ToException_StreamClosedWithGrpcOk_ReportsZero()
    {
        var result = new CResult { ErrorCode = 8, GrpcCode = 0 };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(ex.GrpcCode, Is.EqualTo(0));
    }

    [Test]
    public void ToException_NoGrpcStatus_ReportsNull()
    {
        var result = new CResult { ErrorCode = 9, GrpcCode = -1 };

        var ex = NativeInterop.ToException(ref result);

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.GrpcCode, Is.Null);
    }

    [Test]
    public void ToException_RejectedResultStruct_DoesNotReportGrpcOk()
    {
        var builder = NativeMethods.SdkBuilderNew();
        Assert.That(builder, Is.Not.EqualTo(IntPtr.Zero));
        var result = new CResult { StructSize = 0 };

        // SdkBuilderBuild consumes the builder, including on rejection.
        var sdk = NativeMethods.SdkBuilderBuild(builder, ref result);

        Assert.That(sdk, Is.EqualTo(IntPtr.Zero));
        Assert.That(result.Success, Is.False);
        Assert.That(result.ErrorCode, Is.EqualTo((int)ZerobusErrorCode.None));
        Assert.That(result.GrpcCode, Is.Zero);
        var ex = NativeInterop.ToException(ref result);
        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.Unknown));
        Assert.That(ex.GrpcCode, Is.Null);
        Assert.That(ex.RawMessage, Is.EqualTo("unknown error"));
    }

    [Test]
    public unsafe void ToStreamStats_CopiesFieldsAndTakesMessage()
    {
        var text = "stream failed"u8;
        IntPtr message;
        fixed (byte* data = text)
            message = NativeMethods.AllocCString(data, (nuint)text.Length);
        var native = new CStreamStats
        {
            RecordsInFlight = 3,
            HasLastAckedOffset = true,
            LastAckedOffset = 7,
            Reconnects = 2,
            HasLastError = true,
            LastErrorCode = 8,
            LastErrorGrpcCode = 14,
            LastErrorRetryable = true,
            LastErrorTimestampMs = 1_700_000_000_123,
            LastErrorMessage = message,
        };

        var stats = NativeInterop.ToStreamStats(ref native);

        Assert.That(native.LastErrorMessage, Is.EqualTo(IntPtr.Zero));
        Assert.That(stats.RecordsInFlight, Is.EqualTo(3UL));
        Assert.That(stats.LastAckedOffset, Is.EqualTo(7));
        Assert.That(stats.Reconnects, Is.EqualTo(2UL));
        Assert.That(stats.LastError, Is.Not.Null);
        Assert.That(stats.LastError!.Message, Is.EqualTo("stream failed"));
        Assert.That(stats.LastError.ErrorCode, Is.EqualTo(ZerobusErrorCode.StreamClosed));
        Assert.That(stats.LastError.GrpcCode, Is.EqualTo(14));
        Assert.That(stats.LastError.IsRetryable, Is.True);
        Assert.That(stats.LastError.Timestamp, Is.EqualTo(DateTimeOffset.FromUnixTimeMilliseconds(1_700_000_000_123)));
    }

    [Test]
    public void ToStreamStats_NoAckAndNoError_ReportsNull()
    {
        var native = new CStreamStats { LastAckedOffset = 5, LastErrorGrpcCode = -1 };

        var stats = NativeInterop.ToStreamStats(ref native);

        Assert.That(stats.LastAckedOffset, Is.Null);
        Assert.That(stats.LastError, Is.Null);
        Assert.That(stats.RecordsInFlight, Is.Zero);
        Assert.That(stats.Reconnects, Is.Zero);
    }

    [Test]
    public void ToStreamStats_PresentZeroValues_ReportZeroNotMissing()
    {
        var native = new CStreamStats
        {
            HasLastAckedOffset = true,
            LastAckedOffset = 0,
            HasLastError = true,
            LastErrorCode = 0,
            LastErrorGrpcCode = 0,
        };

        var stats = NativeInterop.ToStreamStats(ref native);

        Assert.That(stats.LastAckedOffset, Is.EqualTo(0));
        Assert.That(stats.LastError, Is.Not.Null);
        Assert.That(stats.LastError!.GrpcCode, Is.EqualTo(0));
    }

    [Test]
    public void ToStreamStats_SaturatedTimestamp_ClampsToMaxValue()
    {
        var native = new CStreamStats { HasLastError = true, LastErrorCode = 8, LastErrorTimestampMs = long.MaxValue };

        var stats = NativeInterop.ToStreamStats(ref native);

        Assert.That(stats.LastError!.Timestamp,
            Is.EqualTo(DateTimeOffset.FromUnixTimeMilliseconds(DateTimeOffset.MaxValue.ToUnixTimeMilliseconds())));
    }

    [Test]
    public void StreamStats_ToString_PrintsFields()
    {
        var native = new CStreamStats
        {
            RecordsInFlight = 1,
            HasLastAckedOffset = true,
            LastAckedOffset = 2,
            Reconnects = 3,
            HasLastError = true,
            LastErrorCode = 8,
            LastErrorGrpcCode = 14,
            LastErrorTimestampMs = 1_700_000_000_123,
        };

        var stats = NativeInterop.ToStreamStats(ref native);

        var text = stats.ToString();
        Assert.That(text, Does.Contain("RecordsInFlight = 1"));
        Assert.That(text, Does.Contain("LastAckedOffset = 2"));
        Assert.That(text, Does.Contain("Reconnects = 3"));
        Assert.That(text, Does.Contain("StreamClosed"));
        Assert.That(stats.LastError!.ToString(), Does.Contain("GrpcCode = 14"));
    }

    [Test]
    public void ToStreamStats_ErrorWithoutGrpcStatus_ReportsNullGrpcCode()
    {
        var native = new CStreamStats { HasLastError = true, LastErrorCode = 13, LastErrorGrpcCode = -1 };

        var stats = NativeInterop.ToStreamStats(ref native);

        Assert.That(stats.LastError!.ErrorCode, Is.EqualTo(ZerobusErrorCode.ConnectionTimeout));
        Assert.That(stats.LastError.GrpcCode, Is.Null);
        Assert.That(stats.LastError.Message, Is.Empty);
    }

    [Test]
    public void StreamGetStats_NullStream_ThrowsInvalidPointer()
    {
        var ex = Assert.Throws<ZerobusException>(() => NativeInterop.StreamGetStats(IntPtr.Zero));

        Assert.That(ex!.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidPointer));
        Assert.That(ex.IsRetryable, Is.False);
    }

    [Test]
    public void RequiresNewerFfi_NamesExportFeatureAndVersion()
    {
        var missing = new EntryPointNotFoundException("missing");
        var ex = NativeMethods.RequiresNewerFfi("zerobus_stream_get_stats", "GetStats", missing);

        Assert.That(ex.InnerException, Is.SameAs(missing));
        Assert.That(ex.ErrorCode, Is.EqualTo(ZerobusErrorCode.InvalidArgument));
        Assert.That(ex.IsRetryable, Is.False);
        Assert.That(ex.GrpcCode, Is.Null);
        Assert.That(ex.RawMessage, Is.EqualTo(
            "The loaded zerobus_ffi native library does not export zerobus_stream_get_stats: missing. GetStats needs zerobus-ffi 2.0.0 or later. Install the native library that matches this SDK version."));
    }

    // A call deferred behind a pending close reads the records when it runs, so the marshal checks each record too.
    [Test]
    public async Task IngestRecordsAsync_RecordSetNullDuringPendingClose_ThrowsWithIndex([Values("json", "proto", "avro")] string kind)
    {
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.NonPublic;
#pragma warning disable ZEROBUS0001 // The typed streams wrap the legacy stream.
        var inner = new ZerobusStream(new IntPtr(1), null);
        var lifetime = typeof(ZerobusStream).GetField("_lifetime", flags)!.GetValue(inner)!;
#pragma warning restore ZEROBUS0001
        var ptr = typeof(StreamLifetime).GetField("_ptr", flags)!;
        var pending = new TaskCompletionSource(new StrongBox<int>(), TaskCreationOptions.RunContinuationsAsynchronously);
        typeof(StreamLifetime).GetField("_pendingClose", flags)!.SetValue(lifetime, pending.Task);
        string[] jsonRecords = ["{}", "{}"];
        byte[][] protoRecords = [[1], [2]];
        try
        {
            // The ingest passes the call-time check and waits for the pending close.
            var task = kind switch
            {
                "json" => new JsonZerobusStream(inner).IngestRecordsAsync(jsonRecords),
                "proto" => new ProtoZerobusStream(inner).IngestRecordsAsync(protoRecords),
                _ => new AvroZerobusStream(inner).IngestRecordsAsync(protoRecords),
            };
            Assert.That(task.IsCompleted, Is.False);
            jsonRecords[1] = null!;
            protoRecords[1] = null!;
            pending.SetResult();

            var ex = Assert.ThrowsAsync<ArgumentNullException>(async () => await task);
            Assert.That(ex!.ParamName, Is.EqualTo("records"));
            Assert.That(ex.Message, Does.Contain("index 1"));
        }
        finally
        {
            ptr.SetValue(lifetime, IntPtr.Zero);
            pending.TrySetResult();
            await inner.DisposeAsync();
        }
    }

#if DEBUG
    [Test]
    public void AsyncSchedule_MissingExport_ReportsRequiredFfi(
        [Values("create", "recreate", "ingest_json_record", "ingest_proto_record", "ingest_json_records",
            "ingest_proto_records", "ingest_avro_record", "ingest_avro_records", "wait_for_offset", "flush",
            "get_unacked_records", "close")] string operation)
    {
        var options = default(CStreamConfigurationOptions);
        var freed = new List<bool>();
        try
        {
            NativeInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException();
            NativeInterop.AfterScheduleThrewForTest = handle => freed.Add(!handle.IsAllocated);
            var ex = Assert.Throws<ZerobusException>(() => _ = operation switch
            {
                "create" => NativeInterop.SdkCreateStreamAsync(IntPtr.Zero, "t", [1], "id", "secret", ref options),
                "recreate" => NativeInterop.SdkRecreateStreamAsync(IntPtr.Zero, IntPtr.Zero),
                "ingest_json_record" => NativeInterop.StreamIngestJsonRecordAsync(IntPtr.Zero, "{}"),
                "ingest_proto_record" => NativeInterop.StreamIngestProtoRecordAsync(IntPtr.Zero, [1]),
                "ingest_json_records" => NativeInterop.StreamIngestJsonRecordsAsync(IntPtr.Zero, ["{}"]),
                "ingest_proto_records" => NativeInterop.StreamIngestProtoRecordsAsync(IntPtr.Zero, [[1]]),
                "ingest_avro_record" => NativeInterop.StreamIngestAvroRecordAsync(IntPtr.Zero, [1]),
                "ingest_avro_records" => NativeInterop.StreamIngestAvroRecordsAsync(IntPtr.Zero, [[1]]),
                "wait_for_offset" => NativeInterop.StreamWaitForOffsetAsync(IntPtr.Zero, 0),
                "flush" => NativeInterop.StreamFlushAsync(IntPtr.Zero),
                "get_unacked_records" => NativeInterop.StreamGetUnackedRecordsAsync(IntPtr.Zero),
                _ => (Task)NativeInterop.StreamCloseAsync(IntPtr.Zero),
            });
            var (export, method) = operation switch
            {
                "create" => ("zerobus_sdk_create_stream_async", "CreateStreamAsync"),
                "recreate" => ("zerobus_sdk_recreate_stream_async", "RecreateStreamAsync"),
                "ingest_json_record" or "ingest_proto_record" or "ingest_avro_record" => ($"zerobus_stream_{operation}_async", "IngestRecordAsync"),
                "ingest_json_records" or "ingest_proto_records" or "ingest_avro_records" => ($"zerobus_stream_{operation}_async", "IngestRecordsAsync"),
                "wait_for_offset" => ("zerobus_stream_wait_for_offset_async", "WaitForOffsetAsync"),
                "flush" => ("zerobus_stream_flush_async", "FlushAsync"),
                "get_unacked_records" => ("zerobus_stream_get_unacked_records_async", "GetUnackedRecordsAsync"),
                _ => ("zerobus_stream_close_async", "CloseAsync"),
            };
            Assert.That(ex!.Message, Does.Contain($"does not export {export}:")
                .And.Contain($"{method} needs zerobus-ffi {NativeMethods.RequiredFfiVersion} or later"));
            Assert.That(ex.InnerException, Is.TypeOf<EntryPointNotFoundException>());
            Assert.That(freed, Is.EqualTo(new[] { true }));
        }
        finally
        {
            NativeInterop.BeforeAsyncScheduleForTest = null;
            NativeInterop.AfterScheduleThrewForTest = null;
        }
    }

    // The mux async calls pass their task in user_data; a schedule that throws frees that handle.
    [Test]
    public void MuxAsyncSchedule_MissingExport_FreesTaskHandle(
        [Values("ingest_json_record", "ingest_proto_record", "ingest_json_records", "ingest_proto_records",
            "wait_for_message_id", "flush", "get_unacked_records")] string operation)
    {
        var freed = new List<bool>();
        try
        {
            NativeInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException();
            NativeInterop.AfterScheduleThrewForTest = handle => freed.Add(!handle.IsAllocated);
            var ex = Assert.Throws<ZerobusException>(() => _ = operation switch
            {
                "ingest_json_record" => NativeInterop.MultiplexedIngestJsonRecordAsync(IntPtr.Zero, "{}"),
                "ingest_proto_record" => NativeInterop.MultiplexedIngestProtoRecordAsync(IntPtr.Zero, [1]),
                "ingest_json_records" => NativeInterop.MultiplexedIngestJsonRecordsAsync(IntPtr.Zero, ["{}"]),
                "ingest_proto_records" => NativeInterop.MultiplexedIngestProtoRecordsAsync(IntPtr.Zero, [[1]]),
                "wait_for_message_id" => NativeInterop.MultiplexedWaitForMessageIdAsync(IntPtr.Zero, 0),
                "flush" => NativeInterop.MultiplexedFlushAsync(IntPtr.Zero),
                _ => (Task)NativeInterop.MultiplexedGetUnackedRecordsAsync(IntPtr.Zero),
            });
            Assert.That(ex!.Message, Does.Contain($"does not export zerobus_multiplexed_stream_{operation}_async:"));
            Assert.That(freed, Is.EqualTo(new[] { true }));
        }
        finally
        {
            NativeInterop.BeforeAsyncScheduleForTest = null;
            NativeInterop.AfterScheduleThrewForTest = null;
        }
    }

    [Test]
    public void HeadersProviderCreateAsync_MissingExport_FreesProviderHandle()
    {
        var provider = new EmptyHeadersProvider();
        var bridge = new HeadersProviderBridge(provider);
        var userData = HeadersProviderBridge.AllocHandle(bridge);
        var freed = new List<bool>();
        try
        {
            NativeInterop.BeforeAsyncScheduleForTest = () => throw new EntryPointNotFoundException();
            NativeInterop.AfterScheduleThrewForTest = handle => freed.Add(!handle.IsAllocated);
            var ex = Assert.Throws<ZerobusException>(() => _ = NativeInterop.SdkCreateStreamWithHeadersProviderAsync(
                IntPtr.Zero, "t", [1], bridge.Callback, userData, bridge.FreeCallback, default));

            Assert.That(ex!.Message, Does.Contain("does not export zerobus_sdk_create_stream_with_headers_provider_async:")
                .And.Contain("CreateStreamWithHeadersProviderAsync needs zerobus-ffi"));
            Assert.That(HeadersProviderBridge.LiveHandleCount(provider), Is.Zero);
            Assert.That(freed, Is.EqualTo(new[] { true }));
        }
        finally
        {
            NativeInterop.BeforeAsyncScheduleForTest = null;
            NativeInterop.AfterScheduleThrewForTest = null;
        }
    }

    private sealed class EmptyHeadersProvider : IHeadersProvider
    {
        public IDictionary<string, string> GetHeaders() => new Dictionary<string, string>();
    }
#endif
}
