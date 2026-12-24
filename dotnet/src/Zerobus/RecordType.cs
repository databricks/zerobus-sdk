namespace Databricks.Zerobus;

/// <summary>
/// Represents the type of records to ingest.
/// </summary>
/// <remarks>
/// The numeric values match the Zerobus wire schema's <c>RecordType</c> enum
/// (and the Rust core's), where <c>3</c> is reserved and Avro is <c>4</c>.
/// </remarks>
public enum RecordType
{
    /// <summary>
    /// No specific record type.
    /// </summary>
    Unspecified = 0,

    /// <summary>
    /// Protocol Buffer encoded records.
    /// </summary>
    Proto = 1,

    /// <summary>
    /// JSON encoded records.
    /// </summary>
    Json = 2,

    /// <summary>
    /// Avro encoded records (Beta). Requires the native library to be built with
    /// the FFI's <c>avro</c> feature and a stream created with
    /// <see cref="ZerobusSdk.CreateAvroStream(Databricks.Zerobus.TableProperties, Databricks.Zerobus.StreamAuth, StreamConfigurationOptions?)"/>,
    /// which takes the writer schema from <see cref="TableProperties.AvroSchema"/>.
    /// </summary>
    Avro = 4,
}
