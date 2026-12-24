namespace Databricks.Zerobus;

/// <summary>
/// How the stream sends dictionary-encoded Arrow columns.
/// </summary>
/// <remarks>
/// <para>Beta: this API may change in a minor release.</para>
/// <para>
/// Zerobus does not support Arrow dictionaries yet. <see cref="Resend"/> and <see cref="Delta"/>
/// with dictionary-encoded columns fail stream creation with
/// <see cref="ZerobusErrorCode.InvalidSchema"/>.
/// </para>
/// </remarks>
public enum ArrowDictionaryHandling
{
    /// <summary>Decode dictionary-encoded columns to plain values before sending. This is the native default.</summary>
    Hydrate,

    /// <summary>Resend a dictionary when its values change.</summary>
    Resend,

    /// <summary>Send dictionary deltas when possible.</summary>
    Delta,
}
