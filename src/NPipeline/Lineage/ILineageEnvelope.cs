using System.Collections.Immutable;

namespace NPipeline.Lineage;

/// <summary>
///     Minimal envelope abstraction for lineage-wrapped data items enabling unwrap without reflection.
/// </summary>
public interface ILineageEnvelope
{
    /// <summary>The underlying data object carried by the envelope.</summary>
    object? Data { get; }

    /// <summary>
    ///     Identifies the item for as long as it stays one item. It is assigned at the source, or at the node that split the
    ///     item off another or made it from several.
    /// </summary>
    Guid CorrelationId { get; }

    /// <summary>Indicates whether this item was selected for lineage collection (sampling).</summary>
    bool Collect { get; }

    /// <summary>Traversal path accumulated for this item.</summary>
    ImmutableArray<string> TraversalPath { get; }

    /// <summary>Recorded lineage events accumulated for this item.</summary>
    ImmutableArray<LineageRecord> LineageRecords { get; }
}
