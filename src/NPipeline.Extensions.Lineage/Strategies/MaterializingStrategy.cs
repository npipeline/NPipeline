using System.Runtime.CompilerServices;
using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

internal sealed class MaterializingStrategy<TIn, TOut> : LineageMappingStrategyBase, ILineageMappingStrategy<TIn, TOut>
{
    public static readonly MaterializingStrategy<TIn, TOut> Instance = new();

    private MaterializingStrategy()
    {
    }

    public async IAsyncEnumerable<LineagePacket<TOut>> MapAsync(IAsyncEnumerable<LineagePacket<TIn>> inputStream, IAsyncEnumerable<TOut> outputStream,
        string nodeId, Guid pipelineId, string? pipelineName, TransformCardinality cardinality, LineageOptions? options, Type? lineageMapperType,
        ILineageMapper? mapperInstance,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var inputs = new List<LineagePacket<TIn>>();

        await foreach (var ip in inputStream.WithCancellation(ct).ConfigureAwait(false))
        {
            inputs.Add(ip);
        }

        var outputs = new List<TOut>();

        await foreach (var op in outputStream.WithCancellation(ct).ConfigureAwait(false))
        {
            outputs.Add(op);
        }

        var recorder = new LineageRecorder(nodeId, pipelineId, pipelineName, options, lineage.Sink);

        await foreach (var packet in MapMaterialized(inputs, outputs, recorder, nodeId, cardinality, options, mapperInstance, lineage, ct)
                           .ConfigureAwait(false))
        {
            yield return packet;
        }

        // The node's per-item state is released by the adapter's cleanup once this stream completes.
    }
}
