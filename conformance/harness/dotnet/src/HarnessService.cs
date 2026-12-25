// TestHarness service: maps each contract RPC onto the .NET Zerobus SDK.
//
// Each RPC is a pass-through to the SDK call of the same shape. The only harness-side work is:
//   (1) streamId -> SDK handle bookkeeping,
//   (2) mapping the SDK's ZerobusException (message + IsRetryable) into the response's SdkError.
//
// Wired: protocol=GRPC with format=JSON (the SDK takes the record string unchanged) and format=PROTO.
// The .NET SDK ingests only pre-encoded proto bytes (Google.Protobuf for C# has no dynamic message),
// so the orchestrator encodes the record and sends it in record_bytes; the harness forwards those
// bytes to the SDK's byte-based ingest and never encodes (issue #1329). AVRO and ARROW_FLIGHT are
// not wired (see EnsureSupported).
//
// Error model: a ZerobusException from the SDK under test is returned in the response's
// SdkError and the RPC returns OK. Any other exception is a harness fault and returns a
// non-OK gRPC status: INVALID_ARGUMENT for input the harness cannot convert, NOT_FOUND for an
// unknown streamId, INTERNAL otherwise. Streams are disposed only at shutdown, so a call after
// Close reaches the SDK and reports its own error in-band.
//
// Concurrency: no harness-side gate. The SDK's stream is thread-safe, so concurrent RPCs on one
// stream go straight to it.

using System.Collections.Concurrent;
using Databricks.Zerobus;
using Google.Protobuf;
using Google.Protobuf.Reflection;
using Grpc.Core;

namespace Zerobus.Conformance.Harness;

public sealed class HarnessService(ILogger<HarnessService> logger, IHostApplicationLifetime lifetime)
    : TestHarness.TestHarnessBase
{
    private readonly ConcurrentDictionary<string, StreamEntry> _streams = new();
    private long _nextStreamId;

    public override async Task<CreateStreamResponse> CreateStream(CreateStreamRequest request, ServerCallContext context)
    {
        EnsureSupported(request.Protocol, request.Format);

        // Fail closed on an object-encoding mode this SDK does not wire: .NET proto ingest takes
        // pre-encoded bytes (no object message), and JSON is a string pass-through (no
        // native-object path). Answer Unwired; the orchestrator checks it against its capability
        // table.
        if (request.Format == RecordFormat.Proto && !request.Preencoded)
        {
            return new CreateStreamResponse
            {
                Unwired = new Unwired { Reason = ".NET proto ingest takes pre-encoded bytes, not an object message" },
            };
        }
        if (request.Format == RecordFormat.Json && request.JsonAsObject)
        {
            return new CreateStreamResponse
            {
                Unwired = new Unwired { Reason = ".NET JSON ingest is a string pass-through, no native-object path" },
            };
        }

        logger.LogInformation("CreateStream endpoint={Endpoint} table={Table} format={Format}",
            request.ServerEndpoint, request.TablePath, request.Format);

        ZerobusSdk? sdk = null;
        try
        {
            // The mock is a local plaintext server that checks no credentials, so the SDK runs
            // with no TLS (http://) and a no-op headers provider (no auth headers). The
            // headers provider path needs no Unity Catalog URL.
            // The .NET SDK ships DisableTls() as a public GA method; the other SDKs gate the
            // equivalent no-TLS path behind a testing feature. Left ungated here to avoid a
            // breaking change to a released method.
            sdk = ZerobusSdk.CreateBuilder()
                .Endpoint($"http://{request.ServerEndpoint}")
                .DisableTls()
                .Build();

            // PROTO: the record arrives pre-encoded in record_bytes; the stream needs the record
            // message's DescriptorProto. JSON: the SDK ingests the record string directly, no
            // descriptor. Only these two are wired (see EnsureSupported).
            var recordType = request.Format == RecordFormat.Proto ? RecordType.Proto : RecordType.Json;
            ReadOnlyMemory<byte>? descriptor = request.Format == RecordFormat.Proto
                ? new ReadOnlyMemory<byte>(ExtractRecordDescriptor(request.FileDescriptorProtoBytes))
                : null;
#pragma warning disable ZEROBUS0001 // The harness exercises the untyped stream for both formats.
            var options = StreamConfigurationOptions.Default with { RecordType = recordType };
#pragma warning restore ZEROBUS0001
            var tableProperties = new TableProperties(request.TablePath, descriptor);

#pragma warning disable ZEROBUS0001 // The harness exercises the untyped stream for both formats.
            var stream = await sdk.CreateStreamAsync(
                tableProperties, StreamAuth.Headers(NoAuthHeadersProvider.Instance), options);
#pragma warning restore ZEROBUS0001

            var streamId = $"stream-{Interlocked.Increment(ref _nextStreamId) - 1}";
            _streams[streamId] = new StreamEntry(sdk, stream, request.Format);
            return new CreateStreamResponse { StreamId = streamId };
        }
        catch (ZerobusException e)
        {
            sdk?.Dispose();
            return new CreateStreamResponse { Error = ToSdkError(e) };
        }
        catch (Exception e)
        {
            sdk?.Dispose();
            throw ToRpc(e);
        }
    }

    public override Task<IngestRecordResponse> IngestRecord(IngestRecordRequest request, ServerCallContext context) =>
        RunOnStreamAsync(
            request.StreamId,
            // PROTO: forward the orchestrator's pre-encoded bytes. JSON: the SDK encodes the string itself.
            async entry => new IngestRecordResponse
            {
                Offset = entry.Format == RecordFormat.Proto
                    ? await entry.Stream.IngestRecordAsync(request.RecordBytes.ToByteArray())
                    : await entry.Stream.IngestRecordAsync(request.RecordJson),
            },
            error => new IngestRecordResponse { Error = error });

    public override Task<IngestRecordsResponse> IngestRecords(IngestRecordsRequest request, ServerCallContext context) =>
        RunOnStreamAsync(
            request.StreamId,
            async entry =>
            {
                // One call to the SDK's batch ingest; it returns the single offset for the batch.
                // PROTO forwards the pre-encoded bytes (byte[][] overload); JSON goes to string[].
                long offset;
                if (entry.Format == RecordFormat.Proto)
                {
                    if (request.RecordBytes.Count == 0)
                    {
                        throw new RpcException(new Status(StatusCode.InvalidArgument,
                            "record_bytes must contain at least one record"));
                    }

                    offset = (await entry.Stream.IngestRecordsAsync(
                        request.RecordBytes.Select(b => b.ToByteArray()).ToArray()))
                        ?? throw new RpcException(new Status(StatusCode.Internal,
                            "batch ingest returned no offset"));
                }
                else
                {
                    if (request.RecordJson.Count == 0)
                    {
                        throw new RpcException(new Status(StatusCode.InvalidArgument,
                            "record_json must contain at least one record"));
                    }

                    offset = (await entry.Stream.IngestRecordsAsync(request.RecordJson.ToArray()))
                        ?? throw new RpcException(new Status(StatusCode.Internal,
                            "batch ingest returned no offset"));
                }

                return new IngestRecordsResponse { Offset = offset };
            },
            error => new IngestRecordsResponse { Error = error });

    public override Task<AwaitResponse> AwaitWriteCompleted(AwaitRequest request, ServerCallContext context) =>
        RunOnStreamAsync(
            request.StreamId,
            async entry =>
            {
                // No harness-side deadline: the SDK's wait is bounded by its own ack/flush timeout
                // and reports its own failure.
                await entry.Stream.WaitForOffsetAsync(request.Offset);
                return new AwaitResponse();
            },
            error => new AwaitResponse { Error = error });

    public override Task<ActionResponse> Flush(FlushRequest request, ServerCallContext context) =>
        RunOnStreamAsync(
            request.StreamId,
            async entry =>
            {
                await entry.Stream.FlushAsync();
                return new ActionResponse();
            },
            error => new ActionResponse { Error = error });

    public override Task<ActionResponse> Close(CloseRequest request, ServerCallContext context) =>
        RunOnStreamAsync(
            request.StreamId,
            async entry =>
            {
                // Close only; no dispose (the SDK's Close does not free native resources, and
                // Dispose is a separate caller action). The entry stays live, so later calls on
                // this id reach the SDK and get its own closed-stream error in-band. Disposal
                // happens at shutdown (CloseAllAsync).
                await entry.Stream.CloseAsync();
                logger.LogInformation("stream closed stream_id={StreamId}", request.StreamId);
                return new ActionResponse();
            },
            error => new ActionResponse { Error = error });

    public override Task<Empty> Shutdown(Empty request, ServerCallContext context)
    {
        logger.LogInformation("Shutdown RPC received");
        // Kestrel finishes this response before the host stops (graceful shutdown).
        lifetime.StopApplication();
        return Task.FromResult(new Empty());
    }

    /// <summary>Closes every stream still open at process exit. Best effort.</summary>
    public async Task CloseAllAsync()
    {
        foreach (var (id, entry) in _streams)
        {
            if (entry.Disposed) continue;
            try
            {
                await entry.Stream.CloseAsync();
            }
            catch (Exception e)
            {
                logger.LogWarning(e, "error closing stream {StreamId} at shutdown", id);
            }
            finally
            {
                await DisposeEntryAsync(entry);
            }
        }
    }

    /// <summary>
    /// Runs one per-stream RPC. A ZerobusException from the SDK becomes the response's SdkError
    /// via <paramref name="fail"/>; any other exception is a harness fault and becomes a gRPC status.
    /// </summary>
    private async Task<TResponse> RunOnStreamAsync<TResponse>(
        string streamId,
        Func<StreamEntry, Task<TResponse>> call,
        Func<SdkError, TResponse> fail)
    {
        var entry = GetEntry(streamId);
        try
        {
            return await call(entry);
        }
        catch (ZerobusException e)
        {
            return fail(ToSdkError(e));
        }
        catch (Exception e)
        {
            throw ToRpc(e);
        }
    }

    private StreamEntry GetEntry(string streamId) =>
        _streams.TryGetValue(streamId, out var entry)
            ? entry
            : throw new RpcException(new Status(StatusCode.NotFound, $"unknown stream_id '{streamId}'"));

    /// <summary>Disposes the stream and its SDK once. Safe to call again; the entry stays registered.</summary>
    private async Task DisposeEntryAsync(StreamEntry entry)
    {
        entry.Disposed = true;
        try
        {
            await entry.Stream.DisposeAsync();
        }
        catch (Exception e)
        {
            logger.LogWarning(e, "error disposing stream");
        }
        finally
        {
            entry.Sdk.Dispose();
        }
    }

    /// <summary>Rejects every protocol/format combination this slice does not implement.</summary>
    private static void EnsureSupported(Protocol protocol, RecordFormat format)
    {
        switch (protocol, format)
        {
            case (Protocol.Grpc, RecordFormat.Json):
            case (Protocol.Grpc, RecordFormat.Proto):
                return;
            case (Protocol.Grpc, RecordFormat.Avro):
                throw new RpcException(new Status(StatusCode.Unimplemented,
                    "TODO(conformance): GRPC + AVRO not implemented in the .NET harness yet (the .NET SDK has no Avro support)"));
            case (Protocol.Grpc, RecordFormat.Arrow):
                throw new RpcException(new Status(StatusCode.Unimplemented,
                    "TODO(conformance): GRPC + ARROW is not a valid pairing; ARROW rides ARROW_FLIGHT"));
            case (Protocol.ArrowFlight, _):
                throw new RpcException(new Status(StatusCode.Unimplemented,
                    "TODO(conformance): ARROW_FLIGHT protocol not implemented in the .NET harness yet (the .NET wrapper does not expose Arrow Flight)"));
            default:
                throw new RpcException(new Status(StatusCode.InvalidArgument,
                    "protocol and format must be specified"));
        }
    }

    /// <summary>
    /// Extracts the record message's serialized DescriptorProto from the contract's whole-file
    /// FileDescriptorProto. The SDK/FFI wants the single message descriptor (the first top-level
    /// message, by convention); Google.Protobuf parses both descriptor types, so this re-slices
    /// with the protobuf library and is not a hand-rolled encoder.
    /// </summary>
    private static byte[] ExtractRecordDescriptor(ByteString fileDescriptorProtoBytes)
    {
        var file = FileDescriptorProto.Parser.ParseFrom(fileDescriptorProtoBytes);
        if (file.MessageType.Count == 0)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "proto schema has no top-level message"));
        }

        return file.MessageType[0].ToByteArray();
    }

    /// <summary>Maps the SDK's error onto the contract's SdkError, keeping the SDK's retryable flag.</summary>
    private static SdkError ToSdkError(ZerobusException e) =>
        new() { Message = e.Message, Retryable = e.IsRetryable };

    /// <summary>Maps a harness-internal error onto a gRPC status.</summary>
    private static RpcException ToRpc(Exception e) => e switch
    {
        RpcException rpc => rpc,
        ArgumentException arg => new RpcException(new Status(StatusCode.InvalidArgument, arg.Message)),
        _ => new RpcException(new Status(StatusCode.Internal, e.Message)),
    };

    #pragma warning disable ZEROBUS0001 // The entry stores the untyped stream.
    private sealed class StreamEntry(ZerobusSdk sdk, ZerobusStream stream, RecordFormat format)
    {
        /// <summary>The SDK is kept alive for as long as the stream it created.</summary>
        public ZerobusSdk Sdk { get; } = sdk;
        public ZerobusStream Stream { get; } = stream;

        /// <summary>The record format the stream was created with; selects the ingest field (PROTO -> bytes, JSON -> string).</summary>
        public RecordFormat Format { get; } = format;

        /// <summary>Set once the stream and its SDK have been disposed.</summary>
        public bool Disposed { get; set; }
    }
    #pragma warning restore ZEROBUS0001
}
