namespace NPipeline.Graph.Validation.Rules;

/// <summary>
///     Reports the problems that each node's options find with themselves.
/// </summary>
internal sealed class NodeOptionsRule : IGraphRule
{
    /// <inheritdoc />
    public string Name => "NodeOptions";

    /// <inheritdoc />
    public bool StopOnError => false;

    /// <inheritdoc />
    public IEnumerable<ValidationIssue> Evaluate(GraphValidationContext context)
    {
        var options = context.Graph.ExecutionOptions.NodeOptions;

        return context.Graph.Nodes.SelectMany(node => options.GetAllOwn(node.Id).SelectMany(own => own.Validate(node)));
    }
}
