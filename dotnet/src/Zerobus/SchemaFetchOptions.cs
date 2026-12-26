namespace Databricks.Zerobus;

/// <summary>
/// Options for <see cref="ProtoSchema.FetchAsync(string, string, string, string, SchemaFetchOptions?, CancellationToken)"/>.
/// </summary>
public sealed record SchemaFetchOptions
{
    /// <summary>
    /// Timeout for each HTTP request the fetch makes: the token request and the table request.
    /// <c>null</c> uses 30 seconds. The fetch can take up to twice this value: 60 seconds by
    /// default. The value must be greater than zero and at most
    /// 4,294,967,295 milliseconds. A fraction rounds up to the next whole millisecond.
    /// </summary>
    public TimeSpan? Timeout { get; init; }
}
