using System.Runtime.CompilerServices;

namespace NPipeline.ErrorHandling;

/// <summary>
///     Remembers which node of a run each failure came from.
/// </summary>
/// <remarks>
///     <para>
///         Node outputs are lazy, so a node's exception surfaces in whichever node is reading at the end of the chain.
///         Every node's output therefore records the failures that leave it. A failure passes the failing node's output
///         first, and the first record wins, so the outputs it passes afterwards change nothing.
///     </para>
///     <para>
///         The exceptions are not changed or wrapped, which keeps retry classification and <c>catch</c> blocks in nodes
///         working on what was thrown. They are held weakly.
///     </para>
/// </remarks>
internal sealed class FailureOrigins
{
    private ConditionalWeakTable<Exception, string>? _nodeIds;

    /// <summary>
    ///     Records that <paramref name="exception" /> left <paramref name="nodeId" />, unless it, or an exception it
    ///     wraps, was already recorded for a node upstream.
    /// </summary>
    public void Record(Exception exception, string nodeId)
    {
        if (Find(exception) is null)
            _ = LazyInitializer.EnsureInitialized(ref _nodeIds).TryAdd(exception, nodeId);
    }

    /// <summary>
    ///     The node <paramref name="exception" />, or the nearest exception it wraps that was recorded, came from; or
    ///     <see langword="null" /> when none was, because the failure never left a node's output.
    /// </summary>
    public string? Find(Exception exception)
    {
        if (Volatile.Read(ref _nodeIds) is not { } nodeIds)
            return null;

        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (nodeIds.TryGetValue(current, out var nodeId))
                return nodeId;
        }

        return null;
    }

    /// <summary>
    ///     Forgets every failure, so that one run's records cannot answer for the next.
    /// </summary>
    public void Clear() => Volatile.Write(ref _nodeIds, null);
}
