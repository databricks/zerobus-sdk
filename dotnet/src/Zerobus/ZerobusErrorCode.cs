namespace Databricks.Zerobus;

/// <summary>
/// Error categories reported by the SDK. Handle unknown values to allow for new categories.
/// </summary>
public enum ZerobusErrorCode
{
    /// <summary>No more specific category is available.</summary>
    Unknown = 0,
    /// <summary>The gRPC channel could not be established.</summary>
    ChannelCreation = 1,
    /// <summary>The server rejected stream creation.</summary>
    CreateStream = 2,
    /// <summary>Establishing a TLS connection failed.</summary>
    TlsConnection = 3,
    /// <summary>The Zerobus endpoint is invalid.</summary>
    InvalidZerobusEndpoint = 4,
    /// <summary>The table name is invalid.</summary>
    InvalidTableName = 5,
    /// <summary>The workspace URL is invalid.</summary>
    InvalidWorkspaceUrl = 6,
    /// <summary>Unity Catalog rejected the token.</summary>
    InvalidToken = 7,
    /// <summary>The stream closed with a gRPC status.</summary>
    StreamClosed = 8,
    /// <summary>An argument is invalid.</summary>
    InvalidArgument = 9,
    /// <summary>The schema is invalid.</summary>
    InvalidSchema = 10,
    /// <summary>The server sent an unexpected response.</summary>
    UnexpectedStreamResponse = 11,
    /// <summary>The operation is invalid in the current state.</summary>
    InvalidState = 12,
    /// <summary>The operation timed out.</summary>
    ConnectionTimeout = 13,
    /// <summary>Obtaining a token failed.</summary>
    TokenFetch = 14,
    /// <summary>A token is temporarily unavailable.</summary>
    TokenTemporarilyUnavailable = 15,
    /// <summary>Fetching the table schema failed.</summary>
    SchemaFetch = 16,
    /// <summary>A unary ingest request failed.</summary>
    UnaryIngest = 17,
    /// <summary>A native argument was missing.</summary>
    InvalidPointer = 18,
    /// <summary>The native library encountered an internal error.</summary>
    NativePanic = 19,
    /// <summary>The same headers provider was invoked concurrently.</summary>
    ConcurrentHeadersCallback = 20,
    /// <summary>An acknowledgment callback called a blocking operation.</summary>
    BlockingInAckCallback = 21,
}
