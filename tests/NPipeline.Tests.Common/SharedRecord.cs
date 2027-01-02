namespace NPipeline.Tests.Common;

/// <summary>
///     A record type that plugins share with the host: this assembly isn't loaded into a <see cref="CollectiblePlugin" />'s
///     context. A plugin can map it with its own options, or derive from it.
/// </summary>
public class SharedRecord
{
    public int Id { get; set; }

    public string? Name { get; set; }
}
