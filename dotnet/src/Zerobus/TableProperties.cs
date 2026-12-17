namespace Databricks.Zerobus;

/// <summary>
/// Contains information about the target Databricks Delta table.
/// </summary>
/// <param name="TableName">
/// Fully qualified table name in the form <c>catalog.schema.table</c>.
/// </param>
/// <param name="DescriptorProto">
/// Protocol buffer descriptor (required for <see cref="RecordType.Proto"/> streams, null for JSON).
/// This should be a serialized <c>DescriptorProto</c>.
/// </param>
public sealed record TableProperties(
    string TableName,
    byte[]? DescriptorProto = null)
{
    /// <summary>
    /// Avro writer schema as a JSON string (Beta). Required for
    /// <see cref="RecordType.Avro"/> streams and mutually exclusive with
    /// <see cref="DescriptorProto"/>; ignored for all other record types.
    /// </summary>
    /// <example>
    /// <code>
    /// var properties = new TableProperties("catalog.schema.table")
    /// {
    ///     AvroSchema = """{"type":"record","name":"r","fields":[{"name":"id","type":"long"}]}""",
    /// };
    /// using var stream = sdk.CreateAvroStream(properties, clientId, clientSecret);
    /// </code>
    /// </example>
    public string? AvroSchema { get; init; }
}
