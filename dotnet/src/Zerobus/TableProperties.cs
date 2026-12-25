namespace Databricks.Zerobus;

/// <summary>
/// Contains information about the target Databricks Delta table.
/// </summary>
/// <param name="TableName">
/// Fully qualified table name in the form <c>catalog.schema.table</c>. It must not contain a
/// NUL character.
/// </param>
/// <param name="DescriptorProto">
/// Protocol buffer descriptor (required for <see cref="RecordType.Proto"/> streams, null for JSON).
/// This should be a non-empty serialized <c>DescriptorProto</c> for protobuf streams.
/// JSON streams reject a descriptor. The caller must not change the memory during stream creation.
/// </param>
public sealed record TableProperties(
    string TableName,
    ReadOnlyMemory<byte>? DescriptorProto = null)
{
    private readonly ReadOnlyMemory<byte>? _descriptorProto = Normalize(DescriptorProto);

    /// <summary>
    /// The serialized protobuf descriptor, or null if none was supplied.
    /// Empty descriptors passed to the constructor or set with <c>init</c> (for example in a
    /// <c>with</c> expression) are treated as null.
    /// </summary>
    public ReadOnlyMemory<byte>? DescriptorProto
    {
        get => _descriptorProto;
        init => _descriptorProto = Normalize(value);
    }

    private static ReadOnlyMemory<byte>? Normalize(ReadOnlyMemory<byte>? descriptor) =>
        descriptor is { IsEmpty: true } ? null : descriptor;
}
