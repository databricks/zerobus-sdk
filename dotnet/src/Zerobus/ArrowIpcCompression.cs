namespace Databricks.Zerobus;

/// <summary>
/// Compression applied to each Arrow IPC batch sent to the server.
/// </summary>
/// <remarks>Beta: this API may change in a minor release.</remarks>
public enum ArrowIpcCompression
{
    /// <summary>No compression.</summary>
    None,

    /// <summary>LZ4 frame compression.</summary>
    Lz4Frame,

    /// <summary>Zstandard compression. This is the native default.</summary>
    Zstd,
}
