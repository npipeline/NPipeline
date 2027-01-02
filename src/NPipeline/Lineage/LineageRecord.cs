using System.Buffers;
using System.Runtime.CompilerServices;

namespace NPipeline.Lineage;

/// <summary>
///     Explicit terminal and non-terminal outcomes for correlation-scoped lineage records.
/// </summary>
public enum LineageOutcomeReason
{
    /// <summary>
    ///     The node passed the item on. On a terminal record, the item was split into several, which are items of their own.
    /// </summary>
    Emitted = 0,

    /// <summary>
    ///     The item was consumed by a sink, or by a node that used it in no output.
    /// </summary>
    ConsumedWithoutEmission = 1,

    /// <summary>
    ///     The item was filtered or skipped.
    /// </summary>
    FilteredOut = 2,

    /// <summary>
    ///     The item was redirected to a dead-letter sink.
    /// </summary>
    DeadLettered = 3,

    /// <summary>
    ///     The item failed processing.
    /// </summary>
    Error = 4,

    /// <summary>
    ///     The item was dropped due to queue backpressure policy.
    /// </summary>
    DroppedByBackpressure = 5,

    /// <summary>
    ///     The item was made by a join. On a terminal record, the item is part of a join's output.
    /// </summary>
    Joined = 6,

    /// <summary>
    ///     The item was made by an aggregate or a batch. On a terminal record, the item is part of an aggregate's output or a
    ///     batch.
    /// </summary>
    Aggregated = 7,
}

/// <summary>
///     A lineage event record for a specific correlation at a specific node.
/// </summary>
/// <param name="CorrelationId">
///     Identifies the item for as long as it stays one item. It is assigned at the source, or at the node that split the item
///     off another or made it from several.
/// </param>
/// <param name="NodeId">Node identifier where this record was produced.</param>
/// <param name="PipelineId">Pipeline identity for the current run.</param>
/// <param name="OutcomeReason">Outcome reason for this record.</param>
/// <param name="IsTerminal">
///     True when the item ended here. An item sent down several branches has a terminal record for each.
/// </param>
/// <param name="TraversalPath">Qualified traversal path known at record time.</param>
/// <param name="PipelineName">Optional pipeline name.</param>
/// <param name="TimestampUtc">UTC timestamp for record creation.</param>
/// <param name="RetryCount">Optional retry count associated with this outcome.</param>
/// <param name="ContributorCorrelationIds">
///     The ids of the items this one was made from: the item it was split off, or the ones a join, an aggregate or a batch
///     combined. Only those whose lineage is collected are listed.
/// </param>
/// <param name="ContributorInputIndices">Optional contributing input indices for mapper/materialized mappings.</param>
/// <param name="InputContributorCount">How many items this one was made from, whether or not they are all listed.</param>
/// <param name="OutputEmissionCount">How many outputs the item has in this node, or null when that is not known.</param>
/// <param name="Cardinality">Observed cardinality at this hop.</param>
/// <param name="InputSnapshot">Optional input snapshot.</param>
/// <param name="OutputSnapshot">Optional output snapshot.</param>
/// <param name="Data">Optional payload data (typically redacted in production).</param>
public sealed record LineageRecord(
    Guid CorrelationId,
    string NodeId,
    Guid PipelineId,
    LineageOutcomeReason OutcomeReason,
    bool IsTerminal,
    IReadOnlyList<string> TraversalPath,
    string? PipelineName = null,
    DateTimeOffset TimestampUtc = default,
    int? RetryCount = null,
    IReadOnlyList<Guid>? ContributorCorrelationIds = null,
    IReadOnlyList<int>? ContributorInputIndices = null,
    int? InputContributorCount = null,
    int? OutputEmissionCount = null,
    ObservedCardinality Cardinality = ObservedCardinality.Unknown,
    object? InputSnapshot = null,
    object? OutputSnapshot = null,
    object? Data = null)
{
    /// <summary>
    ///     Indicates lineage emission was truncated due to configured per-item cap.
    /// </summary>
    public bool Truncated { get; init; }

    /// <summary>
    ///     Returns a record with a normalized timestamp and deterministic contributor ordering.
    /// </summary>
    /// <remarks>
    ///     Returns this record when there is nothing to normalize: it has a timestamp and no contributors. A record with
    ///     contributors is always copied, so it never shares a list the caller can still change.
    /// </remarks>
    public LineageRecord Normalize()
    {
        // The common one-to-one hop: skip the copy, which Normalize would otherwise make for every record.
        if (TimestampUtc != default && ContributorCorrelationIds is null && ContributorInputIndices is null)
            return this;

        var normalizedTime = TimestampUtc == default
            ? DateTimeOffset.UtcNow
            : TimestampUtc;

        return this with
        {
            TimestampUtc = normalizedTime,
            ContributorCorrelationIds = SortDistinct(ContributorCorrelationIds),
            ContributorInputIndices = SortDistinct(ContributorInputIndices),
        };
    }

    /// <summary>
    ///     Returns the contributors sorted ascending with duplicates removed, or null when there are none.
    /// </summary>
    /// <remarks>
    ///     Normalize runs on the per-item lineage path, so this avoids the Distinct/OrderBy/ToArray chain:
    ///     nothing is allocated for the empty case, a single contributor is already normalized, and larger
    ///     lists are sorted and deduplicated in a pooled buffer before one exact-sized array is produced.
    /// </remarks>
    private static IReadOnlyList<T>? SortDistinct<T>(IReadOnlyList<T>? contributors)
        where T : IComparable<T>
    {
        if (contributors is null || contributors.Count == 0)
            return null;

        if (contributors.Count == 1)
            return [contributors[0]];

        var buffer = ArrayPool<T>.Shared.Rent(contributors.Count);

        try
        {
            for (var i = 0; i < contributors.Count; i++)
            {
                buffer[i] = contributors[i];
            }

            var span = buffer.AsSpan(0, contributors.Count);
            span.Sort();

            var distinctCount = 1;

            for (var i = 1; i < span.Length; i++)
            {
                if (span[i].CompareTo(span[distinctCount - 1]) != 0)
                    span[distinctCount++] = span[i];
            }

            return span[..distinctCount].ToArray();
        }
        finally
        {
            ArrayPool<T>.Shared.Return(buffer, RuntimeHelpers.IsReferenceOrContainsReferences<T>());
        }
    }
}
