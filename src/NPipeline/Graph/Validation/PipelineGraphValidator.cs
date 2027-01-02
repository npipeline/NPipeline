using System.Collections.Immutable;
using NPipeline.Graph.Validation.Rules;
using NPipeline.Nodes;

namespace NPipeline.Graph.Validation;

/// <summary>
///     Validates structural correctness and sanity constraints of a <see cref="PipelineGraph" /> using modular rules.
/// </summary>
public static class PipelineGraphValidator
{
    // Core validation rules for pipeline graphs
    private static readonly IReadOnlyList<IGraphRule> CoreRules =
    [
        new UniqueNodeNameRule(),
        new DuplicateNodeIdRule(),
        new EdgeReferenceRule(),
        new SourceAndReachabilityRule(),
        new UnconsumedOutputRule(),
        new JoinInputsRule(),
        new CycleDetectionRule(),
        new ResilienceOptionsRule(),
        new RouteEdgesRule(),
    ];

    // Extended rules (enabled by default, opt-out via builder.WithoutExtendedValidation())
    internal static readonly IReadOnlyList<IGraphRule> ExtendedRules =
    [
        new MissingSinkRule(),
        new SelfLoopRule(),
        new DuplicateEdgeRule(),
        new TypeCompatibilityRule(),
        new NodeOptionsRule(),
    ];

    /// <summary>
    ///     Validates a pipeline graph using core validation rules and any additional rules provided.
    /// </summary>
    /// <param name="graph">The pipeline graph to validate.</param>
    /// <param name="extraRules">Optional additional validation rules to apply.</param>
    /// <returns>A <see cref="PipelineValidationResult" /> containing all validation issues found.</returns>
    public static PipelineValidationResult Validate(PipelineGraph graph, IEnumerable<IGraphRule>? extraRules = null)
    {
        var issues = ImmutableList.CreateBuilder<ValidationIssue>();
        var ctx = new GraphValidationContext(graph);
        var rules = CoreRules.Concat(extraRules ?? []);

        foreach (var r in rules)
        {
            foreach (var issue in r.Evaluate(ctx))
            {
                issues.Add(issue);
            }

            if (r.StopOnError && issues.Any(i => i.Severity == ValidationSeverity.Error))
                break;
        }

        return new PipelineValidationResult(issues.ToImmutable());
    }

    private static bool IsSourceNode(Type nodeType)
    {
        // Check if the type implements any ISourceNode<T>
        return nodeType.GetInterfaces().Any(i =>
            i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ISourceNode<>));
    }

    private static bool IsSinkNode(Type nodeType)
    {
        // Check if the type implements any ISinkNode<T>
        return nodeType.GetInterfaces().Any(i =>
            i.IsGenericType && i.GetGenericTypeDefinition() == typeof(ISinkNode<>));
    }

    private sealed class DuplicateNodeIdRule : IGraphRule
    {
        public string Name => "DuplicateIds";
        public bool StopOnError => true;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var dupGroups = context.Graph.Nodes
                .GroupBy(n => n.Id)
                .Where(g => g.Count() > 1)
                .ToList();

            if (dupGroups.Count > 0)
            {
                var details = dupGroups
                    .Select(g => $"{g.Key}: [{string.Join(", ", g.Select(n => $"{n.Name} ({n.NodeType.Name})"))}]");

                yield return new ValidationIssue(
                    ValidationSeverity.Error,
                    $"Duplicate node IDs detected: {string.Join("; ", details)}",
                    "Structure");
            }
        }
    }

    private sealed class EdgeReferenceRule : IGraphRule
    {
        public string Name => "EdgeReferences";
        public bool StopOnError => true;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var nodeMap = context.Graph.Nodes.ToDictionary(n => n.Id);

            foreach (var e in context.Graph.Edges)
            {
                nodeMap.TryGetValue(e.SourceNodeId, out var src);
                nodeMap.TryGetValue(e.TargetNodeId, out var dst);

                if (src is null)
                {
                    var dstInfo = dst is null
                        ? "(unknown)"
                        : $"'{dst.Name}', {dst.NodeType.Name}";

                    yield return new ValidationIssue(
                        ValidationSeverity.Error,
                        $"Edge references unknown source node '{e.SourceNodeId}' → '{e.TargetNodeId}' ({dstInfo})",
                        "References");
                }

                if (dst is null)
                {
                    var srcInfo = src is null
                        ? "(unknown)"
                        : $"'{src.Name}', {src.NodeType.Name}";

                    yield return new ValidationIssue(
                        ValidationSeverity.Error,
                        $"Edge references unknown target node '{e.TargetNodeId}' ← '{e.SourceNodeId}' ({srcInfo})",
                        "References");
                }
            }
        }
    }

    private sealed class SourceAndReachabilityRule : IGraphRule
    {
        public string Name => "SourcesReachability";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var g = context.Graph;
            var outgoing = context.Outgoing;
            var incoming = context.Incoming;
            var nodeMap = g.Nodes.ToDictionary(n => n.Id);

            if (g.Nodes.Length == 0)
                yield break;

            if (!g.Nodes.Any(n => IsSourceNode(n.NodeType)))
                yield return new ValidationIssue(ValidationSeverity.Error,
                    "Pipeline has no source nodes (at least one ISourceNode<T> is required).", "Sources");

            var sourceCandidates = g.Nodes.Where(n => !incoming.ContainsKey(n.Id)).ToList();

            if (sourceCandidates.Count == 0)
                yield return new ValidationIssue(ValidationSeverity.Error, "Pipeline has no source nodes (nodes with zero inbound edges).", "Sources");

            // A node with no edges at all is reported once, as isolated, rather than also as lacking inbound edges and
            // as unreachable. A lone node is not isolated: there is nothing to connect it to.
            var isolatedIds = g.Nodes.Length > 1
                ? g.Nodes.Where(n => !incoming.ContainsKey(n.Id) && !outgoing.ContainsKey(n.Id)).Select(n => n.Id).ToHashSet()
                : [];

            var nonSourceZeroInbound = sourceCandidates.Where(n => !IsSourceNode(n.NodeType) && !isolatedIds.Contains(n.Id)).ToList();

            if (nonSourceZeroInbound.Count > 0)
            {
                var details = string.Join(", ", nonSourceZeroInbound.Select(n => $"{n.Id} ('{n.Name}', {n.NodeType.Name})"));

                yield return new ValidationIssue(ValidationSeverity.Error,
                    $"Non-source nodes with no inbound edges: {details}", "Sources");
            }

            var actualSourceIds = sourceCandidates.Where(n => IsSourceNode(n.NodeType)).Select(n => n.Id).ToList();
            var reachable = new HashSet<string>();
            var queue = new Queue<string>(actualSourceIds);

            while (queue.Count > 0)
            {
                var current = queue.Dequeue();

                if (!reachable.Add(current))
                    continue;

                if (outgoing.TryGetValue(current, out var targets))
                {
                    foreach (var t in targets)
                    {
                        queue.Enqueue(t);
                    }
                }
            }

            // A node already reported above is not repeated; the nodes downstream of it still are.
            var unreachable = g.Nodes.Select(n => n.Id)
                .Where(id => !reachable.Contains(id) && !isolatedIds.Contains(id) && nonSourceZeroInbound.All(n => n.Id != id))
                .ToList();

            if (unreachable.Count > 0)
            {
                var details = string.Join(", ",
                    unreachable.Select(id => nodeMap.TryGetValue(id, out var n)
                        ? $"{id} ('{n.Name}', {n.NodeType.Name})"
                        : id));

                yield return new ValidationIssue(ValidationSeverity.Error,
                    $"Unreachable nodes (not connected to any source): {details}", "Reachability");
            }

            if (isolatedIds.Count > 0)
            {
                var details = string.Join(", ", g.Nodes.Where(n => isolatedIds.Contains(n.Id)).Select(n => $"{n.Id} ('{n.Name}', {n.NodeType.Name})"));
                yield return new ValidationIssue(ValidationSeverity.Error, $"Isolated nodes (no edges): {details}", "Reachability");
            }
        }
    }

    private sealed class UnconsumedOutputRule : IGraphRule
    {
        public string Name => "UnconsumedOutputs";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            // Nodes with inbound edges but no outbound edges, other than sinks. Fully isolated nodes are reported by
            // SourceAndReachabilityRule.
            var dangling = context.Graph.Nodes
                .Where(n => n.Kind is not (NodeKind.Sink or NodeKind.CompositeOutput))
                .Where(n => context.Incoming.ContainsKey(n.Id) && !context.Outgoing.ContainsKey(n.Id))
                .ToList();

            if (dangling.Count == 0)
                yield break;

            var details = string.Join(", ", dangling.Select(n => $"'{n.Name}' ({n.Id}, {n.Kind})"));
            yield return new ValidationIssue(ValidationSeverity.Error,
                $"The output of these nodes is never consumed; connect each to a downstream node or sink: {details}", "Reachability");
        }
    }

    private sealed class JoinInputsRule : IGraphRule
    {
        public string Name => "JoinInputs";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var joins = context.Graph.Nodes.Where(n => n.Kind == NodeKind.Join).ToList();

            if (joins.Count == 0)
                yield break;

            // Read the definitions from Nodes rather than NodeDefinitionMap: hand-built graphs may leave the map
            // empty, and Nodes is the source of truth either way.
            var nodes = context.Graph.Nodes.ToDictionary(n => n.Id);

            foreach (var join in joins)
            {
                var sides = new List<JoinInputSide?>();
                var upstreamTypes = new List<Type?>();

                foreach (var edge in context.Graph.Edges.Where(e => e.TargetNodeId == join.Id))
                {
                    var source = nodes.GetValueOrDefault(edge.SourceNodeId);
                    var side = JoinEdges.ResolveSide(edge, join, source?.OutputType);

                    // An edge that fits neither input is a type mismatch, which the type rule reports.
                    if (side is null && source?.OutputType is { } type && join.InputType?.IsAssignableFrom(type) == true)
                    {
                        yield return new ValidationIssue(
                            ValidationSeverity.Error,
                            ErrorMessages.JoinInputSideUnknown(source.Name, type, join.Name, join.InputType, join.SecondInputType),
                            "Structure");
                    }

                    sides.Add(side);
                    upstreamTypes.Add(source?.OutputType);
                }

                var hasLeft = sides.Contains(JoinInputSide.Left);
                var hasRight = sides.Contains(JoinInputSide.Right);

                if (hasLeft && hasRight)
                    continue;

                var missing = (hasLeft, hasRight) switch
                {
                    (false, false) => $"left ({join.InputType?.Name}) and right ({join.SecondInputType?.Name}) inputs",
                    (false, true) => $"left input ({join.InputType?.Name})",
                    _ => $"right input ({join.SecondInputType?.Name})",
                };

                var connected = upstreamTypes.Count == 0
                    ? "none"
                    : string.Join(", ", upstreamTypes.Select(t => t?.Name ?? "unknown"));

                yield return new ValidationIssue(ValidationSeverity.Error,
                    $"Join node '{join.Name}' ({join.Id}) is missing its {missing}; connected upstream types: {connected}.",
                    "Structure");
            }
        }
    }

    private sealed class CycleDetectionRule : IGraphRule
    {
        public string Name => "Cycles";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var outgoing = context.Outgoing;
            var temp = new HashSet<string>();
            var perm = new HashSet<string>();
            var stack = new Stack<string>();
            List<string>? foundCycle = null;

            foreach (var n in context.Graph.Nodes)
            {
                if (HasCycle(n.Id))
                {
                    if (foundCycle is not null)
                        yield return new ValidationIssue(ValidationSeverity.Error, $"Cycle detected: {string.Join(" -> ", foundCycle)}", "Cycles");
                    else
                        yield return new ValidationIssue(ValidationSeverity.Error, "Cycle detected in graph (execution requires a DAG).", "Cycles");

                    yield break;
                }
            }

            yield break;

            bool HasCycle(string id)
            {
                if (perm.Contains(id))
                    return false;

                if (!temp.Add(id))
                {
                    stack.Push(id);
                    var arr = stack.Reverse().ToList();
                    var idx = arr.IndexOf(id);
                    foundCycle = arr.Skip(idx).Concat([id]).ToList();
                    return true;
                }

                stack.Push(id);

                if (outgoing.TryGetValue(id, out var targets))
                {
                    foreach (var t in targets)
                    {
                        if (HasCycle(t))
                            return true;
                    }
                }

                temp.Remove(id);
                perm.Add(id);
                stack.Pop();
                return false;
            }
        }
    }

    private sealed class MissingSinkRule : IGraphRule
    {
        public string Name => "MissingSink";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            if (context.Graph.Nodes.Length == 0)
                yield break;

            // A sink is a node with no outgoing edges and kind Sink or CompositeOutput.
            var hasSink = context.Graph.Nodes.Any(n => n.Kind is NodeKind.Sink or NodeKind.CompositeOutput);

            if (!hasSink)
            {
                yield return new ValidationIssue(ValidationSeverity.Error,
                    "Pipeline has no sink nodes (at least one ISinkNode<T> required to materialize results).", "Structure");
            }
        }
    }

    private sealed class SelfLoopRule : IGraphRule
    {
        public string Name => "SelfLoop";
        public bool StopOnError => true;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var nodeMap = context.Graph.Nodes.ToDictionary(n => n.Id);

            foreach (var e in context.Graph.Edges)
            {
                if (e.SourceNodeId == e.TargetNodeId)
                {
                    var n = nodeMap.GetValueOrDefault(e.SourceNodeId);

                    var detail = n is null
                        ? e.SourceNodeId
                        : $"{n.Id} ('{n.Name}', {n.NodeType.Name})";

                    yield return new ValidationIssue(ValidationSeverity.Error, $"Self-loop detected on node {detail}", "Structure");

                    yield break;
                }
            }
        }
    }

    private sealed class DuplicateEdgeRule : IGraphRule
    {
        public string Name => "DuplicateEdge";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var nodeMap = context.Graph.Nodes.ToDictionary(n => n.Id);

            var dupGroups = context.Graph.Edges
                .GroupBy(e => (e.SourceNodeId, e.TargetNodeId, e.SourceOutputName, e.TargetInputName, e.JoinSide))
                .Where(g => g.Count() > 1);

            foreach (var g in dupGroups)
            {
                var srcInfo = nodeMap.TryGetValue(g.Key.SourceNodeId, out var src)
                    ? $"'{src.Name}', {src.NodeType.Name}"
                    : "unknown";

                var dstInfo = nodeMap.TryGetValue(g.Key.TargetNodeId, out var dst)
                    ? $"'{dst.Name}', {dst.NodeType.Name}"
                    : "unknown";

                yield return new ValidationIssue(
                    ValidationSeverity.Error,
                    $"Duplicate edge {g.Key.SourceNodeId} -> {g.Key.TargetNodeId} (count={g.Count()}) [{srcInfo} -> {dstInfo}]",
                    "Structure");
            }
        }
    }

    private sealed class TypeCompatibilityRule : IGraphRule
    {
        public string Name => "TypeCompatibility";
        public bool StopOnError => false;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var nodeMap = context.Graph.Nodes.ToDictionary(n => n.Id);

            foreach (var e in context.Graph.Edges)
            {
                if (!nodeMap.TryGetValue(e.SourceNodeId, out var src) || !nodeMap.TryGetValue(e.TargetNodeId, out var dst))
                    continue; // already handled by earlier rule

                if (src.OutputType is null || dst.InputType is null)
                    continue; // source may be raw or sink w/out typing

                if (dst.Kind == NodeKind.Join)
                {
                    var side = JoinEdges.ResolveSide(e, dst, src.OutputType);

                    var problem = side switch
                    {
                        JoinInputSide.Left when !dst.InputType.IsAssignableFrom(src.OutputType) =>
                            $"not assignable to the left input of join {dst.Id} ('{dst.Name}'), {dst.InputType.Name}",
                        JoinInputSide.Right when dst.SecondInputType?.IsAssignableFrom(src.OutputType) == false =>
                            $"not assignable to the right input of join {dst.Id} ('{dst.Name}'), {dst.SecondInputType.Name}",
                        null when dst.SecondInputType is not null && !dst.InputType.IsAssignableFrom(src.OutputType) =>
                            $"which join {dst.Id} ('{dst.Name}') accepts on neither input ({dst.InputType.Name}, {dst.SecondInputType.Name})",
                        _ => null,
                    };

                    if (problem is not null)
                    {
                        yield return new ValidationIssue(
                            ValidationSeverity.Error,
                            $"Type mismatch: {src.Id} ('{src.Name}', {src.NodeType.Name}) outputs {src.OutputType.Name}, {problem}",
                            "Types");
                    }

                    continue;
                }

                if (!dst.InputType.IsAssignableFrom(src.OutputType))
                {
                    yield return new ValidationIssue(
                        ValidationSeverity.Error,
                        $"Type mismatch: {src.Id} ('{src.Name}', {src.NodeType.Name}) outputs {src.OutputType.Name} not assignable to {dst.Id} ('{dst.Name}', {dst.NodeType.Name}) input {dst.InputType.Name}",
                        "Types");
                }
            }
        }
    }

    private sealed class UniqueNodeNameRule : IGraphRule
    {
        public string Name => "UniqueNodeNames";
        public bool StopOnError => true;

        public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
        {
            var duplicateNames = context.Graph.Nodes
                .GroupBy(n => n.Name)
                .Where(g => g.Count() > 1)
                .Select(g => g.Key)
                .ToList();

            if (duplicateNames.Count > 0)
            {
                yield return new ValidationIssue(
                    ValidationSeverity.Error,
                    $"Duplicate node names detected: {string.Join(", ", duplicateNames)}. Node names must be unique.",
                    "Structure"
                );
            }
        }
    }
}
