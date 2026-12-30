namespace Databricks.Zerobus;

/// <summary>
/// Identifies the kind of a Zerobus error.
/// </summary>
/// <remarks>
/// New values may be added in any release. Treat an unrecognized value as
/// <see cref="Unknown"/>, for example by using a default arm in a switch.
/// </remarks>
public enum ZerobusErrorCode
{
    /// <summary>No error. This value is not used by SDK-thrown exceptions.</summary>
    None = 0,

    /// <summary>Channel creation failed.</summary>
    ChannelCreation = 1,

    /// <summary>Stream creation failed.</summary>
    CreateStream = 2,

    /// <summary>TLS connection failed.</summary>
    TlsConnection = 3,

    /// <summary>The Zerobus endpoint is invalid.</summary>
    InvalidZerobusEndpoint = 4,

    /// <summary>The table name is invalid.</summary>
    InvalidTableName = 5,

    /// <summary>The workspace URL is invalid.</summary>
    InvalidUcEndpoint = 6,

    /// <summary>The workspace token is invalid.</summary>
    InvalidUcToken = 7,

    /// <summary>The server or transport ended the stream, or a flush or wait timed out; see <see cref="ZerobusException.GrpcCode"/>.</summary>
    StreamClosed = 8,

    /// <summary>An argument is invalid, or the native library does not match this SDK.</summary>
    InvalidArgument = 9,

    /// <summary>The SDK could not parse the Avro writer schema, or the server rejected the Arrow stream's schema. An Arrow error describes the stream, not a batch; an Arrow schema the SDK cannot parse is reported as <see cref="InvalidArgument"/>.</summary>
    InvalidSchema = 10,

    /// <summary>The server response was unexpected.</summary>
    UnexpectedStreamResponse = 11,

    /// <summary>The operation isn't valid in the stream's current state, for example an ingest after <c>Close()</c>.</summary>
    InvalidState = 12,

    /// <summary>A connection timed out.</summary>
    ConnectionTimeout = 13,

    /// <summary>Token fetch failed.</summary>
    TokenFetch = 14,

    /// <summary>The token endpoint is temporarily unavailable.</summary>
    TokenTemporarilyUnavailable = 15,

    /// <summary>Schema fetch failed.</summary>
    SchemaFetch = 16,

    /// <summary>Unary ingest failed.</summary>
    UnaryIngest = 17,

    /// <summary>A required native pointer or handle is invalid.</summary>
    InvalidPointer = 18,

    /// <summary>The native library caught a panic.</summary>
    Panic = 19,

    /// <summary>Reserved for concurrent headers callbacks; unused, as a stream runs one callback at a time.</summary>
    ConcurrentHeadersCallback = 20,

    /// <summary>
    /// A blocking SDK call was made from a native callback, such as a synchronous
    /// <c>RecreateStream</c> from a headers provider, token supplier, ack callback, mux ack
    /// callback or async completion callback, or a blocking multiplexed stream call (a sync
    /// create, ingest, wait, flush, close, <c>GetUnackedRecords</c> or <c>Dispose</c>) from
    /// a mux headers provider or a mux ack callback.
    /// </summary>
    BlockingInAckCallback = 21,

    /// <summary>The error kind is unknown.</summary>
    Unknown = 22,
}
