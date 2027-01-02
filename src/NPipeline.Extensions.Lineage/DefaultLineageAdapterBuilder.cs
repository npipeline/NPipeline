using System.Runtime.CompilerServices;
using System.Threading.Channels;
using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Lineage;
using NPipeline.Graph.PipelineDelegates;

namespace NPipeline.Lineage;

internal sealed class DefaultLineageAdapterBuilder
{
    public LineageAdapterDelegate? BuildLineageAdapter<TIn, TOut>(Type? lineageMapperType)
    {
        // Cache strategy and mapper per adapter instance to avoid repeated reflection.
        ILineageMappingStrategy<TIn, TOut>? cachedStrategy = null;
        ILineageMapper? cachedMapper = null;

        if (lineageMapperType is not null)
            cachedMapper = (ILineageMapper)Activator.CreateInstance(lineageMapperType)!;

        return (transformInput, nodeId, context, declaredCardinality, options) =>
        {
            var typedInput = (IDataStream<LineagePacket<TIn>>)transformInput;
            var pipelineId = context.RunIdentity.PipelineId;
            var pipelineName = context.RunIdentity.PipelineName;
            var cancellationToken = context.CancellationToken;

            // The node executor starts the node's lineage state in the run's registry, knowing whether its strategy
            // reports provenance.
            var outcomes = context.Lineage.Outcomes;
            var nodeLineage = outcomes.GetOrBeginNode(nodeId);

            // A strategy that reports each output's input is mapped by index; a declared mapper still wins, and any
            // other node is mapped by position. Chosen now, because it decides how far the pump may read ahead.
            var strategy = nodeLineage.ReportsProvenance && lineageMapperType is null
                ? ProvenanceMappingStrategy<TIn, TOut>.Instance
                : cachedStrategy ??= SelectLineageMappingStrategy<TIn, TOut>(lineageMapperType, declaredCardinality, options);

            // Read typed input once and fan out packets + raw values via channels. The data channel is bounded, so the
            // pump runs at most a buffer ahead of the transform and backpressure reaches the upstream. The packet channel
            // stays unbounded: a strategy drains packets only as outputs arrive, so a filter that drops a long run of
            // items would otherwise block the pump on packets while the transform waits for data.
            var dataChannel = DataChannelCapacity(strategy, options) is { } capacity
                ? Channel.CreateBounded<TIn>(new BoundedChannelOptions(capacity)
                {
                    SingleWriter = true,
                    SingleReader = true,
                    FullMode = BoundedChannelFullMode.Wait,
                })
                : Channel.CreateUnbounded<TIn>(new UnboundedChannelOptions { SingleWriter = true, SingleReader = true });

            var packetChannel = Channel.CreateUnbounded<LineagePacket<TIn>>(new UnboundedChannelOptions { SingleWriter = true, SingleReader = true });

            // The pump starts when the transform or the lineage mapping first reads, not when the node is set up: a
            // transform whose output nothing reads must not pull its input, or the pump would outlive the run. It stops
            // when the transform stops reading, or it would stay blocked on a full data channel.
            var pump = new InputPump<TIn>(typedInput, dataChannel.Writer, packetChannel.Writer, nodeLineage, cancellationToken);

            // Mapping by position needs to know what the node has read, because the pump reads ahead of it.
            var countsInputs = strategy is not ProvenanceMappingStrategy<TIn, TOut>;

            if (countsInputs)
                nodeLineage.StartCountingInputs();

            var unwrappedPipe = new DataStream<TIn>(ReadDataAsync(dataChannel.Reader, pump, nodeLineage, countsInputs, cancellationToken),
                $"Unwrapped_{typedInput.StreamName}");

            return (unwrappedPipe, RewrapFunc);

            IDataStream RewrapFunc(IDataStream outputPipe)
            {
                var typedOutputPipe = (IDataStream<TOut>)outputPipe;

                var rewrappedStream = strategy.MapAsync(
                    ReadPacketsAsync(packetChannel.Reader, pump, cancellationToken),
                    typedOutputPipe,
                    nodeId,
                    pipelineId,
                    pipelineName,
                    declaredCardinality,
                    options,
                    lineageMapperType,
                    cachedMapper,
                    nodeLineage,
                    cancellationToken);

                var cleanupStream = CleanupOnComplete(rewrappedStream, outcomes, nodeId, cancellationToken);
                return new DataStream<LineagePacket<TOut>>(cleanupStream, $"Rewrapped_{outputPipe.StreamName}");
            }

            static async IAsyncEnumerable<LineagePacket<TOut>> CleanupOnComplete(
                IAsyncEnumerable<LineagePacket<TOut>> source,
                LineageNodeOutcomeRegistry outcomes,
                string currentNodeId,
                [EnumeratorCancellation] CancellationToken ct = default)
            {
                try
                {
                    await foreach (var packet in source.WithCancellation(ct).ConfigureAwait(false))
                    {
                        yield return packet;
                    }
                }
                finally
                {
                    outcomes.ClearNode(currentNodeId);
                }
            }
        };

        static async IAsyncEnumerable<TIn> ReadDataAsync(
            ChannelReader<TIn> reader,
            InputPump<TIn> pump,
            LineageNodeOutcomeWriter lineage,
            bool countsInputs,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            pump.EnsureStarted();

            try
            {
                await foreach (var item in reader.ReadAllAsync(ct).ConfigureAwait(false))
                {
                    if (countsInputs)
                        lineage.CountInput();

                    yield return item;
                }
            }
            finally
            {
                // Harmless when the pump already finished; stops it when the transform left early, and waits for it so
                // it is out of the upstream stream before the run disposes that stream.
                await pump.StopAsync().ConfigureAwait(false);
            }
        }

        static async IAsyncEnumerable<LineagePacket<TIn>> ReadPacketsAsync(
            ChannelReader<LineagePacket<TIn>> reader,
            InputPump<TIn> pump,
            [EnumeratorCancellation] CancellationToken ct = default)
        {
            pump.EnsureStarted();

            await foreach (var packet in reader.ReadAllAsync(ct).ConfigureAwait(false))
                yield return packet;
        }
    }

    /// <summary>
    ///     Reads a transform's lineage packets once and fans them out to the raw data the transform consumes and the
    ///     packets the lineage mapping consumes. Started on first read and stopped when the transform stops reading.
    /// </summary>
    private sealed class InputPump<TIn>(
        IDataStream<LineagePacket<TIn>> source,
        ChannelWriter<TIn> dataWriter,
        ChannelWriter<LineagePacket<TIn>> packetWriter,
        LineageNodeOutcomeWriter nodeLineage,
        CancellationToken runToken)
    {
        private readonly object _gate = new();
        private CancellationTokenSource? _cts;
        private Task? _pump;
        private bool _stopped;

        public void EnsureStarted()
        {
            lock (_gate)
            {
                if (_pump is not null || _stopped)
                    return;

                _cts = CancellationTokenSource.CreateLinkedTokenSource(runToken);
                _pump = PumpAsync(_cts.Token);
            }
        }

        public async ValueTask StopAsync()
        {
            Task? pump;
            CancellationTokenSource? cts;

            lock (_gate)
            {
                if (_stopped)
                    return;

                _stopped = true;
                pump = _pump;
                cts = _cts;
            }

            if (pump is null)
            {
                // Never started: complete the channels so a lineage mapping waiting on packets ends.
                packetWriter.TryComplete();
                dataWriter.TryComplete();
                return;
            }

            await cts!.CancelAsync().ConfigureAwait(false);

            // The pump reports its own failures through the channels, so awaiting it never throws.
            await pump.ConfigureAwait(false);
            cts.Dispose();
        }

        private async Task PumpAsync(CancellationToken ct)
        {
            // Off the caller's stack, so the first read does not run the upstream synchronously.
            await Task.Yield();

            try
            {
                long inputIndex = 0;

                await foreach (var packet in source.WithCancellation(ct).ConfigureAwait(false))
                {
                    int[]? ancestryInputIndices = null;

                    if (packet.LineageRecords.Length > 0)
                    {
                        var latestRecord = packet.LineageRecords[^1];

                        if (latestRecord.ContributorInputIndices is { Count: > 0 })
                            ancestryInputIndices = [.. latestRecord.ContributorInputIndices];
                    }

                    // The strategy looks the item's lineage up by its input index, which a node restart preserves.
                    // Registered before the item is written, so it is there when the strategy reads the item.
                    nodeLineage.RegisterInput(inputIndex, packet.CorrelationId, ancestryInputIndices);

                    // Write packet first so strategy input is available before transform output is consumed.
                    await packetWriter.WriteAsync(packet, ct).ConfigureAwait(false);
                    await dataWriter.WriteAsync(packet.Data, ct).ConfigureAwait(false);
                    inputIndex++;
                }

                packetWriter.TryComplete();
                dataWriter.TryComplete();
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                packetWriter.TryComplete();
                dataWriter.TryComplete();
            }
            catch (Exception ex)
            {
                packetWriter.TryComplete(ex);
                dataWriter.TryComplete(ex);
            }
        }
    }

    /// <summary>
    ///     How many items the pump may run ahead of the transform, or null for no bound. Streaming strategies read
    ///     input and output together, so a small buffer suffices. A cap-aware strategy reads up to its cap of input
    ///     before any output, so its buffer must hold the cap. Strategies that materialize the whole input need it all.
    /// </summary>
    private static int? DataChannelCapacity<TIn, TOut>(ILineageMappingStrategy<TIn, TOut> strategy, LineageOptions? options)
    {
        var buffer = Math.Max(1, options?.AdapterBufferSize ?? LineageOptions.Default.AdapterBufferSize);

        return strategy switch
        {
            StreamingOneToOneStrategy<TIn, TOut> or ProvenanceMappingStrategy<TIn, TOut> => buffer,
            CapAwareMaterializingStrategy<TIn, TOut> when options is { MaterializationCap: > 0 and var cap }
                                                          && options.OverflowPolicy != LineageOverflowPolicy.WarnContinue
                => (int)Math.Min(int.MaxValue, (long)cap + buffer),
            _ => null,
        };
    }

    public SinkLineageUnwrapDelegate? BuildSinkLineageUnwrapDelegate<TIn>()
    {
        return (lineageInput, lineageSink, sinkNodeId, pipelineId, pipelineName, options, ct) =>
        {
            if (lineageInput is not IDataStream<LineagePacket<TIn>> stronglyTyped)
            {
                var expectedType = typeof(IDataStream<LineagePacket<TIn>>);
                var actualType = lineageInput.GetType();

                throw new InvalidCastException(
                    $"Sink lineage input contract mismatch for expected payload '{typeof(TIn).Name}'. " +
                    $"Expected '{expectedType.AssemblyQualifiedName ?? expectedType.FullName ?? expectedType.Name}' " +
                    $"but got '{actualType.AssemblyQualifiedName ?? actualType.FullName ?? actualType.Name}'.");
            }

            var stream = Project(stronglyTyped, ct);

            return new DataStream<TIn>(stream, $"Unwrapped_{lineageInput.StreamName}");

            async IAsyncEnumerable<TIn> Project(IDataStream<LineagePacket<TIn>> input, [EnumeratorCancellation] CancellationToken token)
            {
                var recorder = new LineageRecorder(sinkNodeId, pipelineId, pipelineName, options, lineageSink);

                await foreach (var packet in input.WithCancellation(token).ConfigureAwait(false))
                {
                    await recorder.ConsumeAsync(packet, token).ConfigureAwait(false);
                    yield return packet.Data;
                }
            }
        };
    }

    private static ILineageMappingStrategy<TIn, TOut> SelectLineageMappingStrategy<TIn, TOut>(
        Type? mapperType,
        TransformCardinality cardinality,
        LineageOptions? options)
    {
        if (mapperType is null && cardinality == TransformCardinality.OneToOne)
            return StreamingOneToOneStrategy<TIn, TOut>.Instance;

        var cap = options?.MaterializationCap;

        if (cap is not null && cap > 0)
            return CapAwareMaterializingStrategy<TIn, TOut>.Instance;

        return MaterializingStrategy<TIn, TOut>.Instance;
    }
}
