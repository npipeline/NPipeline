using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

/// <summary>
///     The default for a node that neither reports where its outputs came from nor declares a cardinality or a mapper.
/// </summary>
internal sealed class StreamingOneToOneStrategy<TIn, TOut> : LineageMappingStrategyBase, ILineageMappingStrategy<TIn, TOut>
{
    public static readonly StreamingOneToOneStrategy<TIn, TOut> Instance = new();

    private StreamingOneToOneStrategy()
    {
    }

    public IAsyncEnumerable<LineagePacket<TOut>> MapAsync(IAsyncEnumerable<LineagePacket<TIn>> inputStream, IAsyncEnumerable<TOut> outputStream,
        string nodeId, Guid pipelineId, string? pipelineName, TransformCardinality cardinality, LineageOptions? options, Type? lineageMapperType,
        ILineageMapper? mapperInstance, LineageNodeOutcomeWriter lineage, CancellationToken ct) =>
        MapByPosition(inputStream, outputStream, new LineageRecorder(nodeId, pipelineId, pipelineName, options, lineage.Sink), nodeId, cardinality, options,
            lineage, ct);
}
