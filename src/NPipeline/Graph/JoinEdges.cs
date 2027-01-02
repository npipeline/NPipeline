using NPipeline.Nodes;

namespace NPipeline.Graph;

/// <summary>
///     Decides which input of a join an edge feeds. Validation and execution both ask here, so they cannot disagree.
/// </summary>
internal static class JoinEdges
{
    /// <summary>
    ///     Returns the side an edge feeds, or null when it has no <see cref="Edge.JoinSide" /> and its source's output type
    ///     does not settle it.
    /// </summary>
    public static JoinInputSide? ResolveSide(Edge edge, NodeDefinition join, Type? sourceOutputType)
    {
        if (edge.JoinSide is { } side)
            return side;

        if (sourceOutputType is null || join.InputType is null || join.SecondInputType is null)
            return null;

        return (Fits(join.InputType), Fits(join.SecondInputType)) switch
        {
            (true, false) => JoinInputSide.Left,
            (false, true) => JoinInputSide.Right,
            (true, true) when join.InputType == join.SecondInputType => null,
            (true, true) when join.InputType == sourceOutputType => JoinInputSide.Left,
            (true, true) when join.SecondInputType == sourceOutputType => JoinInputSide.Right,
            _ => null,
        };

        bool Fits(Type inputType) => inputType.IsAssignableFrom(sourceOutputType);
    }
}
