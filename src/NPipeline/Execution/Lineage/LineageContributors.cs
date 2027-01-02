using System.Collections.Immutable;
using NPipeline.Lineage;

namespace NPipeline.Execution.Lineage;

/// <summary>
///     The inputs that one output of a join, an aggregate or a batch was made from.
/// </summary>
/// <remarks>
///     Keeps what the output's lineage record says about its inputs, not the inputs themselves, so an aggregate over a long
///     window stays as small as its accumulator. At most <paramref name="maxListed" /> inputs are listed one by one; the
///     rest are only counted.
/// </remarks>
internal sealed class LineageContributors(int maxListed)
{
    private List<Guid>? _correlationIds;
    private List<int>? _inputIndices;

    /// <summary>Gets how many inputs contributed, listed or not.</summary>
    public int Count { get; private set; }

    /// <summary>Gets whether any contributor arrived with lineage.</summary>
    public bool HasLineage { get; private set; }

    /// <summary>Gets whether lineage is collected for any contributor, and so for the output.</summary>
    public bool Collect { get; private set; }

    /// <summary>Gets every node any contributor passed through, in the order they were first seen.</summary>
    public ImmutableArray<string> TraversalPath { get; private set; } = [];

    /// <summary>
    ///     Gets the correlation ids of the listed contributors. Only those whose lineage is collected are listed, because
    ///     nothing is recorded under the ids of the others.
    /// </summary>
    public IReadOnlyList<Guid>? CorrelationIds => _correlationIds;

    /// <summary>Gets the listed contributors' indices in the node's input.</summary>
    public IReadOnlyList<int>? InputIndices => _inputIndices;

    public void Add(ILineageEnvelope? input, long index)
    {
        Count++;

        if (input is null)
            return;

        TraversalPath = HasLineage
            ? Union(TraversalPath, input.TraversalPath)
            : input.TraversalPath;

        HasLineage = true;

        if (!input.Collect)
            return;

        Collect = true;
        _correlationIds ??= [];

        if (_correlationIds.Count >= maxListed)
            return;

        _correlationIds.Add(input.CorrelationId);
        (_inputIndices ??= []).Add((int)Math.Min(index, int.MaxValue));
    }

    // Paths are a few segments long and nearly always the same, so a scan per segment beats hashing them.
    private static ImmutableArray<string> Union(ImmutableArray<string> path, ImmutableArray<string> other)
    {
        foreach (var segment in other)
        {
            if (!path.Contains(segment))
                path = path.Add(segment);
        }

        return path;
    }
}
