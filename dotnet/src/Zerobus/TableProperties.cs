namespace Databricks.Zerobus;

/// <summary>
/// Contains information about the target Databricks Delta table.
/// </summary>
/// <param name="TableName">
/// Fully qualified table name in the form <c>catalog.schema.table</c>.
/// </param>
/// <param name="DescriptorProto">
/// Protocol buffer descriptor (required for <see cref="RecordType.Proto"/> streams, null for JSON).
/// This should be a non-empty serialized <c>DescriptorProto</c> for protobuf streams.
/// JSON streams reject a descriptor. The caller must not change the memory during stream creation.
/// A null <c>byte[]</c> converts to empty memory, not a null descriptor; pass null explicitly.
/// </param>
public sealed record TableProperties(
    string TableName,
    ReadOnlyMemory<byte>? DescriptorProto = null);
