using System.Runtime.CompilerServices;
using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

internal sealed class CapAwareMaterializingStrategy<TIn, TOut> : LineageMappingStrategyBase, ILineageMappingStrategy<TIn, TOut>
{
    public static readonly CapAwareMaterializingStrategy<TIn, TOut> Instance = new();

    private CapAwareMaterializingStrategy()
    {
    }

    public async IAsyncEnumerable<LineagePacket<TOut>> MapAsync(IAsyncEnumerable<LineagePacket<TIn>> inputStream, IAsyncEnumerable<TOut> outputStream,
        string nodeId, Guid pipelineId, string? pipelineName, TransformCardinality cardinality, LineageOptions? options, Type? lineageMapperType,
        ILineageMapper? mapperInstance,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken ct)
    {
        if (options?.MaterializationCap is not (> 0 and var cap))
        {
            await foreach (var pkt in MaterializingStrategy<TIn, TOut>.Instance
                               .MapAsync(inputStream, outputStream, nodeId, pipelineId, pipelineName, cardinality, options, lineageMapperType,
                                   mapperInstance, lineage, ct).ConfigureAwait(false))
            {
                yield return pkt;
            }

            yield break;
        }

        var inputs = new BufferedStream<LineagePacket<TIn>>(inputStream.GetAsyncEnumerator(ct));
        await using var inputsScope = inputs.ConfigureAwait(false);
        var outputs = new BufferedStream<TOut>(outputStream.GetAsyncEnumerator(ct));
        await using var outputsScope = outputs.ConfigureAwait(false);

        await inputs.FillAsync(cap).ConfigureAwait(false);
        await outputs.FillAsync(cap).ConfigureAwait(false);

        var recorder = new LineageRecorder(nodeId, pipelineId, pipelineName, options, lineage.Sink);

        if (inputs.Buffer.Count > cap || outputs.Buffer.Count > cap)
        {
            if (options.OverflowPolicy == LineageOverflowPolicy.Strict)
                throw new InvalidOperationException($"[NPipeline.Lineage] Materialization cap exceeded for node '{nodeId}' (cap={cap}).");

            options.OnMismatch?.Invoke(new LineageMismatchContext(nodeId, inputs.Buffer.Count, outputs.Buffer.Count, [], [], []));

            if (options.WarnOnMismatch)
                LineageMappingLogMessages.CapExceeded(lineage.Logger, nodeId, cap, options.OverflowPolicy.ToString());

            if (options.OverflowPolicy == LineageOverflowPolicy.Degrade)
            {
                await foreach (var packet in MapByPosition(inputs.ReadAllAsync(), outputs.ReadAllAsync(), recorder, nodeId, cardinality, options, lineage, ct)
                                   .ConfigureAwait(false))
                {
                    yield return packet;
                }

                yield break;
            }

            await inputs.FillAsync(int.MaxValue).ConfigureAwait(false);
            await outputs.FillAsync(int.MaxValue).ConfigureAwait(false);
        }

        await foreach (var packet in MapMaterialized(inputs.Buffer, outputs.Buffer, recorder, nodeId, cardinality, options, mapperInstance, lineage, ct)
                           .ConfigureAwait(false))
        {
            yield return packet;
        }
    }

    /// <summary>
    ///     A stream that can be read ahead into a buffer and then read from the start.
    /// </summary>
    private sealed class BufferedStream<T>(IAsyncEnumerator<T> source) : IAsyncDisposable
    {
        public List<T> Buffer { get; } = [];

        public ValueTask DisposeAsync() => source.DisposeAsync();

        /// <summary>
        ///     Buffers up to one item more than <paramref name="cap" />, which shows that there are more without losing it.
        /// </summary>
        public async ValueTask FillAsync(int cap)
        {
            while (Buffer.Count <= cap && await source.MoveNextAsync().ConfigureAwait(false))
                Buffer.Add(source.Current);
        }

        public async IAsyncEnumerable<T> ReadAllAsync()
        {
            foreach (var item in Buffer)
                yield return item;

            while (await source.MoveNextAsync().ConfigureAwait(false))
                yield return source.Current;
        }
    }
}
