using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.Logging;

namespace NPipeline.Lineage;

[ExcludeFromCodeCoverage]
internal static partial class LineageMappingLogMessages
{
    [LoggerMessage(1, LogLevel.Warning,
        "Node {NodeId} read {InputCount} items and emitted {OutputCount}, but lineage expects one output for each input. Every item was delivered, but some "
        + "may have the lineage of another, or none. Declare what the node does with [TransformCardinality], or with an ILineageMapper")]
    public static partial void CardinalityMismatch(ILogger logger, string nodeId, long inputCount, long outputCount);

    [LoggerMessage(2, LogLevel.Warning,
        "Node {NodeId} has more items than the lineage materialization cap of {Cap}. Its overflow policy is {Policy}")]
    public static partial void CapExceeded(ILogger logger, string nodeId, int cap, string policy);

    [LoggerMessage(3, LogLevel.Warning, "Node {NodeId} yielded an output whose input is unknown, so the output starts lineage of its own")]
    public static partial void UnknownInput(ILogger logger, string nodeId);
}
