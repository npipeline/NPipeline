using NPipeline.Graph;
using NPipeline.Graph.Validation;

namespace NPipeline.Configuration;

/// <summary>
///     Options that can be set for one node, or for every node of a pipeline, with
///     <c>PipelineBuilder.SetNodeOptions</c> and <c>PipelineBuilder.SetDefaultNodeOptions</c>.
/// </summary>
/// <remarks>
///     Implement it on a type of your own to give a node, or an execution strategy, options that are set where the pipeline
///     is defined. They are looked up by type, so each kind of options needs its own type. Read them while the pipeline runs
///     with <c>context.NodeEnvironment.NodeOptions.Get&lt;MyOptions&gt;(nodeId)</c>.
/// </remarks>
public interface INodeOptions
{
    /// <summary>
    ///     Checks the options against the node they are set for. The issues are reported when the pipeline is validated.
    /// </summary>
    /// <param name="node">The node the options are set for.</param>
    /// <returns>The problems found. None by default.</returns>
    IEnumerable<ValidationIssue> Validate(NodeDefinition node) => [];
}
