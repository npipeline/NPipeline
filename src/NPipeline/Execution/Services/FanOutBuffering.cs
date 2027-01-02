using NPipeline.DataFlow.Branching;
using NPipeline.Execution.Annotations;
using NPipeline.Graph;
using NPipeline.Nodes;

namespace NPipeline.Execution.Services;

/// <summary>
///     Decides how many items a fan-out node buffers for each of its edges.
/// </summary>
/// <remarks>
///     <para>
///         A fan-out feeds its edges in lockstep, so a full edge holds back all of them. That is backpressure as long as
///         every edge is being read. It is a hang if the full edge has to wait for a reader that is itself waiting for an
///         item from another edge, which takes one of two things downstream:
///     </para>
///     <list type="bullet">
///         <item>a node that reads its inputs one after another, such as a concatenation;</item>
///         <item>
///             a node that reads its whole input before it returns, because the sinks on the other edges start only once
///             every other node has returned.
///         </item>
///     </list>
///     <para>
///         Every hang of the first kind is a cycle of nodes waiting on each other. In such a cycle each fan-out reaches a
///         one-after-another reader by following edges downstream, even when none of its own branches rejoin, so looking
///         downstream is enough to rule them all out.
///     </para>
/// </remarks>
internal static class FanOutBuffering
{
    /// <summary>
    ///     Returns the capacity of each edge of a node, or null for unbounded.
    /// </summary>
    /// <param name="graph">The graph being run.</param>
    /// <param name="nodeId">The fan-out node.</param>
    /// <param name="nodeInstances">The run's node instances.</param>
    /// <param name="outOfStepReader">
    ///     The downstream node that a bounded buffer could hang on, when that is why the result is null.
    /// </param>
    public static int? ResolveCapacity(
        PipelineGraph graph,
        string nodeId,
        IReadOnlyDictionary<string, INode> nodeInstances,
        out string? outOfStepReader)
    {
        outOfStepReader = null;
        var annotations = graph.ExecutionOptions.NodeExecutionAnnotations;

        if (annotations?.GetValueOrDefault(ExecutionAnnotationKeys.BranchOptionsForNode(nodeId)) is BranchOptions options)
            return options.PerSubscriberBufferCapacity;

        var capacity = annotations?.GetValueOrDefault(ExecutionAnnotationKeys.GlobalBranchingCapacity) as int?
                       ?? BranchOptions.DefaultPerSubscriberBufferCapacity;

        if (capacity <= 0)
            return null;

        outOfStepReader = FindOutOfStepReader(graph, nodeId, nodeInstances);

        return outOfStepReader is null
            ? capacity
            : null;
    }

    private static string? FindOutOfStepReader(PipelineGraph graph, string fanOutId, IReadOnlyDictionary<string, INode> nodeInstances)
    {
        var topology = GraphTopology.For(graph);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        var pending = new Stack<string>();
        pending.Push(fanOutId);

        while (pending.TryPop(out var nodeId))
        {
            foreach (var edge in topology.OutgoingFrom(nodeId))
            {
                var targetId = edge.TargetNodeId;

                if (!seen.Add(targetId))
                    continue;

                if (graph.NodeDefinitionMap.TryGetValue(targetId, out var target) &&
                    MayReadOutOfStep(target, nodeInstances.GetValueOrDefault(targetId), topology))
                    return targetId;

                pending.Push(targetId);
            }
        }

        return null;
    }

    private static bool MayReadOutOfStep(NodeDefinition node, INode? instance, GraphTopology topology)
    {
        if (node.Kind is NodeKind.Join)
            return instance is not IReadsInputLazily;

        var readsOneInputAtATime = node.HasCustomMerge || node.MergeStrategy is not (null or MergeType.Interleave);

        if (readsOneInputAtATime && topology.IncomingEdges[node.Id].Skip(1).Any())
            return true;

        if (node.Kind is NodeKind.Sink or NodeKind.CompositeOutput)
            return false;

        // Nothing ever reads it. Validation rejects this, unless it is turned off.
        if (topology.OutgoingFrom(node.Id).IsEmpty)
            return true;

        return node.Kind is NodeKind.Aggregate
            ? instance is not IReadsInputLazily
            : instance is null || NodeExecutionStrategyResolver.Resolve(node, instance) is not (IReadsInputLazily or IResumableExecutionStrategy);
    }
}
