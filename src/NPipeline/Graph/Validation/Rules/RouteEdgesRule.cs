using NPipeline.DataFlow.Routing;
using NPipeline.Execution.Annotations;

namespace NPipeline.Graph.Validation.Rules;

/// <summary>
///     Rejects an edge from a route node that no route rule feeds, such as one added with a plain <c>Connect</c>. A route
///     sends items only to the outputs its rules name, so the node at the other end would silently receive nothing.
/// </summary>
internal sealed class RouteEdgesRule : IGraphRule
{
    /// <inheritdoc />
    public string Name => "RouteEdges";

    /// <inheritdoc />
    public bool StopOnError => false;

    /// <inheritdoc />
    public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
    {
        var graph = context.Graph;
        var annotations = graph.ExecutionOptions.NodeExecutionAnnotations;

        foreach (var route in graph.Nodes.Where(static node => node.Kind == NodeKind.Route))
        {
            object? annotation = null;
            _ = annotations?.TryGetValue(ExecutionAnnotationKeys.RouteOptionsForNode(route.Id), out annotation);

            var options = annotation as IRouteOptions;
            var outputs = options?.OutputNames ?? [];

            foreach (var edge in graph.Edges.Where(edge => edge.SourceNodeId == route.Id))
            {
                if (edge.SourceOutputName is { } output && (output == options?.OtherwiseOutputName || outputs.Contains(output)))
                    continue;

                var target = graph.Nodes.FirstOrDefault(node => node.Id == edge.TargetNodeId)?.Name ?? edge.TargetNodeId;

                yield return new ValidationIssue(
                    ValidationSeverity.Error,
                    ErrorMessages.RouteEdgeHasNoRule(route.Name, target, edge.SourceOutputName),
                    "Structure");
            }
        }
    }
}
