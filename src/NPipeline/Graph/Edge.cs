using NPipeline.Nodes;

namespace NPipeline.Graph;

/// <summary>
///     Represents a directed edge connecting two nodes in the pipeline graph.
/// </summary>
/// <param name="SourceNodeId">The ID of the source node.</param>
/// <param name="TargetNodeId">The ID of the target node.</param>
/// <param name="SourceOutputName">The name of the source node's output port (optional, for nodes with multiple outputs).</param>
/// <param name="TargetInputName">The name of the target node's input port (optional, for nodes with multiple inputs).</param>
/// <param name="JoinSide">
///     The input of a join the edge feeds. The builder always sets it. When it is null on an edge into a join, the input is the
///     one whose type the source's output fits, and validation fails if that is not exactly one. Ignored for other nodes.
/// </param>
public sealed record Edge(
    string SourceNodeId,
    string TargetNodeId,
    string? SourceOutputName = null,
    string? TargetInputName = null,
    JoinInputSide? JoinSide = null);
