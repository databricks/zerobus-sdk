using System.Diagnostics;
using System.Text;

namespace Databricks.Zerobus.Tests;

/// <summary>A TraceListener that keeps everything written to it, for asserts.</summary>
internal sealed class CapturingTraceListener : TraceListener
{
    private readonly StringBuilder _text = new();

    public string Text
    {
        get
        {
            lock (_text)
                return _text.ToString();
        }
    }

    public override void Write(string? message)
    {
        lock (_text)
            _text.Append(message);
    }

    public override void WriteLine(string? message)
    {
        lock (_text)
            _text.AppendLine(message);
    }
}
