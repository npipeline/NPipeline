using System.Runtime.CompilerServices;
using NPipeline.Attributes.Lineage;
using NPipeline.Configuration;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

/// <summary>
///     Base class providing shared lineage mapping helper methods for strategy implementations.
/// </summary>
/// <remarks>
///     Lineage only describes a run. However a node's outputs relate to its inputs, a mapping passes on every output, in
///     order, as soon as it can.
/// </remarks>
internal abstract class LineageMappingStrategyBase
{
    private static int OutcomePriority(LineageOutcomeReason reason)
    {
        return reason switch
        {
            LineageOutcomeReason.DeadLettered => 700,
            LineageOutcomeReason.Error => 600,
            LineageOutcomeReason.FilteredOut => 500,
            LineageOutcomeReason.DroppedByBackpressure => 400,
            LineageOutcomeReason.Aggregated => 300,
            LineageOutcomeReason.Joined => 200,
            LineageOutcomeReason.ConsumedWithoutEmission => 150,
            _ => 100,
        };
    }

    private static LineageOutcomeReason MergeOutcomeReason(LineageOutcomeReason current, LineageOutcomeReason candidate) =>
        OutcomePriority(candidate) >= OutcomePriority(current)
            ? candidate
            : current;

    /// <summary>
    ///     The outcome the execution strategy recorded for an input item, or <paramref name="baseOutcome" /> when that says
    ///     more, and how often the item was retried.
    /// </summary>
    protected static (LineageOutcomeReason Outcome, int? RetryCount) ResolveRecordedOutcome(
        LineageNodeOutcomeWriter lineage,
        long inputIndex,
        LineageOutcomeReason baseOutcome)
    {
        if (!lineage.TryGetOutcome(inputIndex, out var recorded))
            return (baseOutcome, null);

        var retryCount = recorded.RetryCount > 0
            ? recorded.RetryCount
            : (int?)null;

        // The registry already resolves a replayed item's recorded outcome; merging with the base keeps the
        // higher-priority of the two.
        return (MergeOutcomeReason(baseOutcome, recorded.OutcomeReason), retryCount);
    }

    /// <summary>
    ///     As <see cref="ResolveRecordedOutcome(LineageNodeOutcomeWriter,long,LineageOutcomeReason)" />, across several items.
    /// </summary>
    private static (LineageOutcomeReason Outcome, int? RetryCount) ResolveRecordedOutcome(
        LineageNodeOutcomeWriter lineage,
        IReadOnlyList<int> inputIndices,
        LineageOutcomeReason baseOutcome)
    {
        var outcome = baseOutcome;
        int? maxRetryCount = null;

        foreach (var inputIndex in inputIndices)
        {
            (outcome, var retryCount) = ResolveRecordedOutcome(lineage, inputIndex, outcome);

            if (retryCount > (maxRetryCount ?? 0))
                maxRetryCount = retryCount;
        }

        return (outcome, maxRetryCount);
    }

    /// <summary>
    ///     Maps the node's outputs once all of its inputs and outputs are in memory.
    /// </summary>
    /// <remarks>
    ///     A declared mapper says which inputs each output came from. Without one, positions can only be trusted when there
    ///     is an output for every input, or when the node says it is one-to-one, so otherwise the outputs start lineage of
    ///     their own.
    /// </remarks>
    protected static async IAsyncEnumerable<LineagePacket<TOut>> MapMaterialized<TIn, TOut>(
        List<LineagePacket<TIn>> inputs,
        List<TOut> outputs,
        LineageRecorder recorder,
        string nodeId,
        TransformCardinality cardinality,
        LineageOptions? options,
        ILineageMapper? mapper,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // The rest were read ahead of a node that stopped early and never saw them.
        if (lineage.InputsRead is { } inputsRead && inputsRead < inputs.Count)
            inputs.RemoveRange((int)inputsRead, inputs.Count - (int)inputsRead);

        var contributorsByOutput = mapper is not null
            ? MapContributors(inputs, outputs, mapper, nodeId)
            : inputs.Count == outputs.Count || cardinality == TransformCardinality.OneToOne
                ? [.. Enumerable.Range(0, outputs.Count).Select(i => i < inputs.Count ? new[] { i } : [])]
                : new int[outputs.Count][];

        var outputsByInput = new int[inputs.Count];
        var mergedInputs = new bool[inputs.Count];

        foreach (var contributors in contributorsByOutput)
        {
            foreach (var index in contributors ?? [])
            {
                outputsByInput[index]++;
                mergedInputs[index] |= contributors!.Length > 1;
            }
        }

        if (cardinality == TransformCardinality.OneToOne && inputs.Count != outputs.Count)
            ReportMismatch(nodeId, inputs.Count, outputs.Count, options, lineage, () => DescribeMismatch(nodeId, contributorsByOutput, outputsByInput));

        // A mapper accounts for every output, so one it gives no inputs came from none.
        var hasUnexplainedOutputs = mapper is null && contributorsByOutput.Any(static contributors => contributors is null or []);

        for (var i = 0; i < inputs.Count; i++)
        {
            // Its one output carries its lineage on.
            if (outputsByInput[i] == 1 && !mergedInputs[i])
                continue;

            if (outputsByInput[i] == 0)
            {
                await EndUnmatchedAsync(recorder, inputs[i], i, hasUnexplainedOutputs, lineage, cancellationToken).ConfigureAwait(false);
                continue;
            }

            var (outcome, retryCount) = ResolveRecordedOutcome(lineage, i, mergedInputs[i]
                ? LineageOutcomeReason.Aggregated
                : LineageOutcomeReason.Emitted);

            await recorder.EndAsync(inputs[i], outcome, retryCount, outputsByInput[i], cancellationToken).ConfigureAwait(false);
        }

        for (var i = 0; i < outputs.Count; i++)
        {
            switch (contributorsByOutput[i])
            {
                case null or []:
                    yield return recorder.Mint(outputs[i], i);
                    break;

                case [var index]:
                {
                    var (outcome, retryCount) = ResolveRecordedOutcome(lineage, index, LineageOutcomeReason.Emitted);

                    yield return outputsByInput[index] == 1
                        ? recorder.Continue(inputs[index], outputs[i], outcome, retryCount, options?.CaptureAncestryMapping == true && mapper is not null
                            ? [index]
                            : null)
                        : recorder.Split(inputs[index], index, outputs[i], outcome, retryCount, outputsByInput[index]);

                    break;
                }

                case var indices:
                {
                    var contributors = new LineageContributors(LineageRecorder.MaxContributors(options));

                    foreach (var index in indices)
                        contributors.Add(inputs[index], index);

                    var (outcome, retryCount) = ResolveRecordedOutcome(lineage, indices, LineageOutcomeReason.Aggregated);
                    yield return recorder.Merge(outputs[i], i, contributors, outcome, retryCount, CommonCount(indices, outputsByInput));
                    break;
                }
            }
        }
    }

    /// <summary>
    ///     Maps the node's outputs as they arrive, by pairing the nth output with the nth input.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         That is right for a node that emits one output for each input it reads. An output that comes before the node has
    ///         read the input it would pair with shows that the node is not one of those, and from then on the outputs start
    ///         lineage of their own. The pairing never waits for such an input: the node may not read it until the output has
    ///         been taken.
    ///     </para>
    ///     <para>
    ///         An input with no output of its own ends here: where the node stops being one-to-one, or at the end.
    ///     </para>
    /// </remarks>
    protected static async IAsyncEnumerable<LineagePacket<TOut>> MapByPosition<TIn, TOut>(
        IAsyncEnumerable<LineagePacket<TIn>> inputStream,
        IAsyncEnumerable<TOut> outputStream,
        LineageRecorder recorder,
        string nodeId,
        TransformCardinality cardinality,
        LineageOptions? options,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var inputs = inputStream.GetAsyncEnumerator(cancellationToken);
        await using var inputsScope = inputs.ConfigureAwait(false);
        var inputCount = 0L;
        var outputCount = 0L;
        var pairs = true;

        await foreach (var output in outputStream.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            var index = outputCount++;

            if (pairs && await ReadInputAsync().ConfigureAwait(false))
            {
                var (outcome, retryCount) = ResolveRecordedOutcome(lineage, index, LineageOutcomeReason.Emitted);
                yield return recorder.Continue(inputs.Current, output, outcome, retryCount);

                // Reached once the consumer asks for the next item, so the item's lineage can be released. Without
                // this a 1:1 node holds one entry per item for the whole stream.
                lineage.Forget(index);
                continue;
            }

            if (pairs && cardinality == TransformCardinality.OneToOne && options?.Strict == true)
                ReportCountMismatch();

            pairs = false;
            await EndReadInputsAsync().ConfigureAwait(false);
            yield return recorder.Mint(output, index);
        }

        await EndReadInputsAsync().ConfigureAwait(false);

        if (cardinality == TransformCardinality.OneToOne && inputCount != outputCount)
            ReportCountMismatch();

        async ValueTask<bool> ReadInputAsync()
        {
            if (inputCount >= (lineage.InputsRead ?? long.MaxValue) || !await inputs.MoveNextAsync().ConfigureAwait(false))
                return false;

            inputCount++;
            return true;
        }

        async ValueTask EndReadInputsAsync()
        {
            while (await ReadInputAsync().ConfigureAwait(false))
            {
                var index = inputCount - 1;
                await EndUnmatchedAsync(recorder, inputs.Current, index, !pairs, lineage, cancellationToken).ConfigureAwait(false);
                lineage.Forget(index);
            }
        }

        void ReportCountMismatch() => ReportMismatch(nodeId, inputCount, outputCount, options, lineage, () => new LineageMismatchContext(
            nodeId,
            (int)Math.Min(inputCount, int.MaxValue),
            (int)Math.Min(outputCount, int.MaxValue),
            ListRange(outputCount, inputCount),
            ListRange(inputCount, outputCount),
            []));
    }

    /// <summary>
    ///     Ends an item none of the node's outputs was paired with.
    /// </summary>
    /// <param name="recorder">The node's recorder.</param>
    /// <param name="input">The item.</param>
    /// <param name="index">The item's index in the node's input.</param>
    /// <param name="mayHaveOutput">Whether the node has outputs that were not paired with an input, which can include the item's.</param>
    /// <param name="lineage">The node's lineage state.</param>
    /// <param name="cancellationToken">A token that stops the write.</param>
    private static ValueTask EndUnmatchedAsync<TIn>(LineageRecorder recorder, LineagePacket<TIn> input, long index, bool mayHaveOutput,
        LineageNodeOutcomeWriter lineage, CancellationToken cancellationToken)
    {
        var (outcome, retryCount) = ResolveRecordedOutcome(lineage, index, mayHaveOutput
            ? LineageOutcomeReason.Emitted
            : LineageOutcomeReason.ConsumedWithoutEmission);

        return recorder.EndAsync(input, outcome, retryCount, outcome == LineageOutcomeReason.Emitted
            ? null
            : 0, cancellationToken);
    }

    /// <summary>
    ///     Reports that a one-to-one node read and emitted different numbers of items, and throws in strict mode.
    /// </summary>
    private static void ReportMismatch(string nodeId, long inputCount, long outputCount, LineageOptions? options, LineageNodeOutcomeWriter lineage,
        Func<LineageMismatchContext> describe)
    {
        options?.OnMismatch?.Invoke(describe());

        if (options?.Strict == true)
        {
            throw new InvalidOperationException(
                $"Lineage cardinality mismatch in node '{nodeId}': inputs={inputCount}, outputs={outputCount}. Declare intended cardinality with [TransformCardinality] or adjust transform for 1:1.");
        }

        if (options?.WarnOnMismatch == true)
            LineageMappingLogMessages.CardinalityMismatch(lineage.Logger, nodeId, inputCount, outputCount);
    }

    private static LineageMismatchContext DescribeMismatch(string nodeId, int[]?[] contributorsByOutput, int[] outputsByInput)
    {
        List<int> missingInputs = [];
        List<int> extraOutputs = [];
        List<LineageAggregatedGroup> aggregated = [];

        for (var i = 0; i < outputsByInput.Length; i++)
        {
            if (outputsByInput[i] == 0)
                missingInputs.Add(i);
        }

        for (var i = 0; i < contributorsByOutput.Length; i++)
        {
            if (contributorsByOutput[i] is not { Length: > 0 } contributors)
                extraOutputs.Add(i);
            else if (contributors.Length > 1)
                aggregated.Add(new LineageAggregatedGroup(i, contributors));
        }

        return new LineageMismatchContext(nodeId, outputsByInput.Length, contributorsByOutput.Length, missingInputs, extraOutputs, aggregated);
    }

    /// <summary>
    ///     Asks a mapper which inputs each output came from. An output it says nothing about has none.
    /// </summary>
    private static int[]?[] MapContributors<TIn, TOut>(List<LineagePacket<TIn>> inputs, List<TOut> outputs, ILineageMapper mapper, string nodeId)
    {
        var mapping = mapper.MapInputToOutputs(inputs.Cast<object>().ToList(), outputs.Cast<object>().ToList(), new LineageMappingContext(nodeId));
        var contributorsByOutput = new int[outputs.Count][];

        foreach (var record in mapping.Records)
        {
            if (record.OutputIndex >= 0 && record.OutputIndex < outputs.Count)
                contributorsByOutput[record.OutputIndex] = [.. record.InputIndices.Where(i => i >= 0 && i < inputs.Count).Distinct()];
        }

        return contributorsByOutput;
    }

    /// <summary>
    ///     The number of outputs the inputs have, or null when it differs between them.
    /// </summary>
    private static int? CommonCount(int[] inputIndices, int[] outputsByInput)
    {
        var count = outputsByInput[inputIndices[0]];

        return Array.TrueForAll(inputIndices, i => outputsByInput[i] == count)
            ? count
            : null;
    }

    private static IReadOnlyList<int> ListRange(long start, long end) =>
        end > start && start <= int.MaxValue
            ? [.. Enumerable.Range((int)start, (int)Math.Min(end - start, int.MaxValue - start))]
            : [];
}
