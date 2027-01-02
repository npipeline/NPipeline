using System.Runtime.CompilerServices;
using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

/// <summary>
///     Maps each output to the input item that produced it, as reported by the node's execution strategy (or, for a
///     stream transform, by the node), instead of by position.
/// </summary>
/// <remarks>
///     <para>
///         The strategy reports each output's input index just before it yields the output, so when an output arrives
///         here its report is already queued. Pairing by index is right whatever the node does between input and
///         output: skip or dead-letter an item, drop it under backpressure, filter it, expand it into several outputs,
///         or complete items out of order.
///     </para>
///     <para>
///         An item that ends here has no packet to carry its lineage to a sink node, so its lineage is written here,
///         with the reason it ended: it has no output, or its outputs are new items because it was split or batched.
///     </para>
///     <para>
///         Only the input packets between the oldest unfinished item and the newest item read are held. A finished
///         item's lineage state is removed from the node's registry, so neither grows with the length of the stream.
///     </para>
/// </remarks>
internal sealed class ProvenanceMappingStrategy<TIn, TOut> : LineageMappingStrategyBase, ILineageMappingStrategy<TIn, TOut>
{
    public static readonly ProvenanceMappingStrategy<TIn, TOut> Instance = new();

    private ProvenanceMappingStrategy()
    {
    }

    public async IAsyncEnumerable<LineagePacket<TOut>> MapAsync(IAsyncEnumerable<LineagePacket<TIn>> inputStream, IAsyncEnumerable<TOut> outputStream,
        string nodeId, Guid pipelineId, string? pipelineName, TransformCardinality cardinality, LineageOptions? options, Type? lineageMapperType,
        ILineageMapper? mapperInstance,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken ct)
    {
        var recorder = new LineageRecorder(nodeId, pipelineId, pipelineName, options, lineage.Sink);
        var inputs = new PendingInputs(inputStream.GetAsyncEnumerator(ct));
        var outputCount = 0L;
        var warnedUnknown = false;

        await using (inputs.ConfigureAwait(false))
        {
            await foreach (var output in outputStream.WithCancellation(ct).ConfigureAwait(false))
            {
                var outputIndex = outputCount++;
                LineageProvenance? source = null;

                // Items that ended without an output since the previous output are reported ahead of this one.
                while (lineage.TryTakeProvenance(out var report))
                {
                    if (report.Kind == LineageProvenanceKind.Done)
                    {
                        await EndAsync(report, inputs, lineage, recorder, ct).ConfigureAwait(false);
                        continue;
                    }

                    source = report;
                    break;
                }

                if (source is { Kind: LineageProvenanceKind.MergedOutput } merged)
                {
                    yield return await MergeAsync(merged, output, outputIndex, inputs, lineage, recorder, options, ct).ConfigureAwait(false);

                    continue;
                }

                var pending = source is { } found
                    ? await inputs.GetAsync(found.InputIndex).ConfigureAwait(false)
                    : null;

                if (pending is null)
                {
                    // No report, or one for an item already finished (an unordered restart can deliver an item twice).
                    if (!warnedUnknown)
                    {
                        warnedUnknown = true;
                        LineageMappingLogMessages.UnknownInput(lineage.Logger, nodeId);
                    }

                    yield return recorder.Mint(output, outputIndex);

                    continue;
                }

                var index = source!.Value.InputIndex;

                var (outcome, retryCount) = pending.Packet.Collect
                    ? ResolveRecordedOutcome(lineage, index, LineageOutcomeReason.Emitted)
                    : default;

                if (source.Value.Kind == LineageProvenanceKind.PartialOutput)
                {
                    pending.Outputs++;
                    yield return recorder.Split(pending.Packet, index, output, outcome, retryCount);

                    continue;
                }

                Finish(index, inputs, lineage);
                yield return recorder.Continue(pending.Packet, output, outcome, retryCount);
            }

            // Items that ended after the last output. Every report is made before the node's output completes.
            while (lineage.TryTakeProvenance(out var report))
            {
                if (report.Kind == LineageProvenanceKind.Done)
                    await EndAsync(report, inputs, lineage, recorder, ct).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    ///     Ends the items an output was made from, and starts the output's lineage.
    /// </summary>
    private static async ValueTask<LineagePacket<TOut>> MergeAsync(LineageProvenance report, TOut output, long outputIndex, PendingInputs inputs,
        LineageNodeOutcomeWriter lineage, LineageRecorder recorder, LineageOptions? options, CancellationToken ct)
    {
        var contributors = new LineageContributors(LineageRecorder.MaxContributors(options));

        for (var index = report.InputIndex; index < report.InputIndex + report.Count; index++)
        {
            // Null when the item was finished already: a replay after a restart can report it again.
            if (await inputs.GetAsync(index).ConfigureAwait(false) is not { } pending)
                continue;

            contributors.Add(pending.Packet, index);
            await recorder.EndAsync(pending.Packet, LineageOutcomeReason.Aggregated, null, 1, ct).ConfigureAwait(false);
            Finish(index, inputs, lineage);
        }

        return recorder.Merge(output, outputIndex, contributors, LineageOutcomeReason.Aggregated, emissionCount: 1);
    }

    /// <summary>
    ///     Finishes an item that has no more outputs, and ends its lineage.
    /// </summary>
    private static async ValueTask EndAsync(LineageProvenance report, PendingInputs inputs, LineageNodeOutcomeWriter lineage, LineageRecorder recorder,
        CancellationToken ct)
    {
        // Null when the item was finished already: a replay after a restart can report it again.
        if (await inputs.GetAsync(report.InputIndex).ConfigureAwait(false) is not { } pending)
            return;

        var (outcome, retryCount) = ResolveRecordedOutcome(lineage, report.InputIndex, report.Outcome);
        await recorder.EndAsync(pending.Packet, outcome, retryCount, pending.Outputs, ct).ConfigureAwait(false);
        Finish(report.InputIndex, inputs, lineage);
    }

    private static void Finish(long index, PendingInputs inputs, LineageNodeOutcomeWriter lineage)
    {
        inputs.Remove(index);
        lineage.Forget(index);
    }

    private sealed class PendingInput(LineagePacket<TIn> packet)
    {
        public LineagePacket<TIn> Packet { get; } = packet;

        /// <summary>Gets or sets how many outputs the item has so far.</summary>
        public int Outputs { get; set; }
    }

    /// <summary>
    ///     The node's input packets, read on demand in input order and held until their item is finished.
    /// </summary>
    private sealed class PendingInputs(IAsyncEnumerator<LineagePacket<TIn>> enumerator) : IAsyncDisposable
    {
        private readonly Dictionary<long, PendingInput> _pending = [];
        private bool _ended;
        private long _read;

        public ValueTask DisposeAsync() => enumerator.DisposeAsync();

        /// <summary>
        ///     Gets the packet of the item at <paramref name="index" />, or null when that item is finished already or the
        ///     input ended before it.
        /// </summary>
        /// <remarks>
        ///     The adapter writes an item's packet before it hands the item to the node, so a packet for an item the node
        ///     has reported on is always there to read.
        /// </remarks>
        public async ValueTask<PendingInput?> GetAsync(long index)
        {
            if (_pending.TryGetValue(index, out var pending))
                return pending;

            while (_read <= index && !_ended)
            {
                if (await enumerator.MoveNextAsync().ConfigureAwait(false))
                    _pending[_read++] = new PendingInput(enumerator.Current);
                else
                    _ended = true;
            }

            return _pending.GetValueOrDefault(index);
        }

        public void Remove(long index)
        {
            _ = _pending.Remove(index);
        }
    }
}
