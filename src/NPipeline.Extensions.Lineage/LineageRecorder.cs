using System.Collections.Immutable;
using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization;
using NPipeline.Configuration;
using NPipeline.Execution.Caching;
using NPipeline.Execution.Lineage;

namespace NPipeline.Lineage;

/// <summary>
///     Carries items' lineage through one node in one run, and writes it where it ends there.
/// </summary>
/// <remarks>
///     <para>
///         An item keeps its correlation id while it stays one item. <see cref="Continue{TIn,TOut}" /> passes it on. Where
///         one item becomes several (<see cref="Split{TIn,TOut}" />) or several become one (<see cref="Merge{TOut}" />), the
///         outputs are new items with ids of their own, whose first record names the items they came from, and the inputs
///         end (<see cref="EndAsync" />). So an id always stands for one item, with one place where it ended.
///     </para>
///     <para>
///         A packet carries the records of its item, and of the items that was split from, until the item ends. Ending an
///         item writes only its own records, because the others are written where their items end.
///     </para>
/// </remarks>
internal sealed class LineageRecorder(string nodeId, Guid pipelineId, string? pipelineName, LineageOptions? options, ILineageSink? sink)
{
    private static readonly CollectibleAwareSerializerOptions SnapshotSerializerOptions = new(new JsonSerializerOptions(JsonSerializerDefaults.Web)
    {
        ReferenceHandler = ReferenceHandler.IgnoreCycles,
    });

    // A packet that reaches this node by two branches brings the records made before the branches parted twice. The table holds
    // its keys weakly, so it keeps no record alive once no packet refers to it.
    private readonly ConditionalWeakTable<LineageRecord, object?> _written = [];

    private readonly int _maxRecords = options is { MaxHopRecordsPerItem: > 0 and var max }
        ? max
        : int.MaxValue;

    /// <summary>Gets how this node appears in a traversal path.</summary>
    public string PathSegment { get; } = $"{pipelineId:N}::{nodeId}";

    /// <summary>
    ///     Gets how many contributors a record may list.
    /// </summary>
    public static int MaxContributors(LineageOptions? options)
    {
        var max = options?.MaxContributorsPerRecord ?? LineageOptions.Default.MaxContributorsPerRecord;

        return max > 0
            ? max
            : int.MaxValue;
    }

    /// <summary>
    ///     Passes an item's lineage on to the one output the node made from it.
    /// </summary>
    public LineagePacket<TOut> Continue<TIn, TOut>(LineagePacket<TIn> input, TOut output, LineageOutcomeReason outcome = LineageOutcomeReason.Emitted,
        int? retryCount = null, IReadOnlyList<int>? inputIndices = null)
    {
        var path = input.TraversalPath.Add(PathSegment);
        var records = input.LineageRecords;

        if (input.Collect && records.Length < _maxRecords)
        {
            records = records.Add(CreateRecord(input.CorrelationId, path, outcome, false, ObservedCardinality.One, null, inputIndices, inputIndices?.Count, 1,
                input.Data, output, retryCount, records.Length + 1 >= _maxRecords));
        }

        return new LineagePacket<TOut>(output, input.CorrelationId, path) { Collect = input.Collect, LineageRecords = records };
    }

    /// <summary>
    ///     Starts the lineage of one of several outputs the node made from an item.
    /// </summary>
    /// <param name="input">The item.</param>
    /// <param name="inputIndex">The item's index in the node's input.</param>
    /// <param name="output">The output.</param>
    /// <param name="outcome">The outcome of the item in this node.</param>
    /// <param name="retryCount">How often the item was retried, or null when it was not.</param>
    /// <param name="emissionCount">How many outputs the item has, or null when that is not known yet.</param>
    public LineagePacket<TOut> Split<TIn, TOut>(LineagePacket<TIn> input, long inputIndex, TOut output,
        LineageOutcomeReason outcome = LineageOutcomeReason.Emitted, int? retryCount = null, int? emissionCount = null)
    {
        var correlationId = LineageId.New();
        var path = input.TraversalPath.Add(PathSegment);
        var records = input.LineageRecords;

        if (input.Collect)
        {
            // This record is the only link between the two items, so at the limit it replaces the item's history instead of
            // being dropped.
            if (records.Length >= _maxRecords)
                records = [];

            records = records.Add(CreateRecord(correlationId, path, outcome, false, ObservedCardinality.One, [input.CorrelationId],
                ListIndices([(int)Math.Min(inputIndex, int.MaxValue)]), 1, emissionCount, input.Data, output, retryCount, records.Length + 1 >= _maxRecords));
        }

        return new LineagePacket<TOut>(output, correlationId, path) { Collect = input.Collect, LineageRecords = records };
    }

    /// <summary>
    ///     Starts the lineage of an output the node made from any number of items. With none, or none that has lineage, the
    ///     output is sampled like an item from a source.
    /// </summary>
    /// <param name="output">The output.</param>
    /// <param name="outputIndex">The output's index in the node's output.</param>
    /// <param name="contributors">The items.</param>
    /// <param name="outcome">How the node combined them.</param>
    /// <param name="retryCount">How often the items were retried, or null when they were not.</param>
    /// <param name="emissionCount">How many outputs each of the items has, or null when that is not known.</param>
    public LineagePacket<TOut> Merge<TOut>(TOut output, long outputIndex, LineageContributors contributors, LineageOutcomeReason outcome,
        int? retryCount = null, int? emissionCount = null)
    {
        var correlationId = LineageId.New();

        var collect = contributors.HasLineage
            ? contributors.Collect
            : LineageSampling.IsSampled(correlationId, outputIndex, options);

        var path = contributors.TraversalPath.Add(PathSegment);
        ImmutableArray<LineageRecord> records = [];

        if (collect)
        {
            var cardinality = contributors.Count switch
            {
                0 => ObservedCardinality.Zero,
                1 => ObservedCardinality.One,
                _ => ObservedCardinality.Many,
            };

            var correlationIds = options?.IncludeContributorCorrelationIds == true
                ? contributors.CorrelationIds
                : null;

            records =
            [
                CreateRecord(correlationId, path, outcome, false, cardinality, correlationIds, ListIndices(contributors.InputIndices), contributors.Count,
                    emissionCount, null, output, retryCount, _maxRecords == 1),
            ];
        }

        return new LineagePacket<TOut>(output, correlationId, path) { Collect = collect, LineageRecords = records };
    }

    /// <summary>
    ///     Starts the lineage of an output whose inputs are not known. It is sampled like an item from a source.
    /// </summary>
    public LineagePacket<TOut> Mint<TOut>(TOut output, long outputIndex)
    {
        var correlationId = LineageId.New();
        var collect = LineageSampling.IsSampled(correlationId, outputIndex, options);
        ImmutableArray<string> path = [PathSegment];

        ImmutableArray<LineageRecord> records = collect
            ? [CreateRecord(correlationId, path, LineageOutcomeReason.Emitted, false, ObservedCardinality.Zero, null, null, null, null, null, output, null, _maxRecords == 1)]
            : [];

        return new LineagePacket<TOut>(output, correlationId, path) { Collect = collect, LineageRecords = records };
    }

    /// <summary>
    ///     Writes the lineage of an item that ends in this node: its own records so far, and a final one.
    /// </summary>
    /// <param name="input">The item.</param>
    /// <param name="outcome">Why it ended.</param>
    /// <param name="retryCount">How often it was retried, or null when it was not.</param>
    /// <param name="emissionCount">How many outputs it is part of, or null when that is not known.</param>
    /// <param name="cancellationToken">A token that stops the write.</param>
    public async ValueTask EndAsync(ILineageEnvelope input, LineageOutcomeReason outcome, int? retryCount, int? emissionCount,
        CancellationToken cancellationToken)
    {
        if (sink is null || !input.Collect || (outcome == LineageOutcomeReason.DroppedByBackpressure && options?.EmitBackpressureDropRecords == false))
            return;

        await WriteHistoryAsync(input, sink, cancellationToken).ConfigureAwait(false);

        // Without its outputs to follow, an item that was split or merged looks unfinished. One that was filtered out,
        // dead-lettered or dropped has nothing to follow, so its reason is always written.
        var livesOn = outcome is LineageOutcomeReason.Emitted or LineageOutcomeReason.Joined or LineageOutcomeReason.Aggregated;

        if (livesOn && options?.EnsurePerInputTerminalRecord == false)
            return;

        var cardinality = emissionCount switch
        {
            null => ObservedCardinality.Unknown,
            0 => ObservedCardinality.Zero,
            1 => ObservedCardinality.One,
            _ => ObservedCardinality.Many,
        };

        // Written whatever the limit on records per item, or an item at the limit would never be seen to end.
        var record = CreateRecord(input.CorrelationId, input.TraversalPath.Add(PathSegment), outcome, true, cardinality, null, null, null, emissionCount,
            input.Data, null, retryCount, input.LineageRecords.Length >= _maxRecords);

        await sink.RecordAsync(record, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Writes the lineage of an item a sink node consumed: its own records so far, and a final one.
    /// </summary>
    public async ValueTask ConsumeAsync<T>(LineagePacket<T> input, CancellationToken cancellationToken)
    {
        if (sink is null || !input.Collect)
            return;

        await WriteHistoryAsync(input, sink, cancellationToken).ConfigureAwait(false);

        if (options?.EnsurePerInputTerminalRecord == false)
            return;

        // What the item was made from is on its first record, and repeated here so that the final record says it without
        // the others, which the fast profile does not write.
        LineageRecord? origin = null;
        LineageRecord? latest = null;

        foreach (var record in input.LineageRecords)
        {
            if (record.CorrelationId != input.CorrelationId)
                continue;

            latest = record;

            if (origin is null && (record.InputContributorCount is not null || record.ContributorCorrelationIds is not null))
                origin = record;
        }

        var correlationIds = origin?.ContributorCorrelationIds ?? (options?.IncludeContributorCorrelationIds == true
            ? [input.CorrelationId]
            : null);

        var final = new LineageRecord(
            input.CorrelationId,
            nodeId,
            pipelineId,
            LineageOutcomeReason.ConsumedWithoutEmission,
            true,
            input.TraversalPath.Add(PathSegment),
            pipelineName,
            DateTimeOffset.UtcNow,
            latest?.RetryCount,
            correlationIds,
            origin?.ContributorInputIndices,
            origin?.InputContributorCount ?? 1,
            null,
            latest?.Cardinality ?? ObservedCardinality.One,
            null,
            null,
            options?.RedactData == true
                ? null
                : input.Data)
        {
            Truncated = input.LineageRecords.Length >= _maxRecords,
        };

        await sink.RecordAsync(final.Normalize(), cancellationToken).ConfigureAwait(false);
    }

    internal static object? SnapshotValue(object? value, LineageOptions? options)
    {
        if (options?.CaptureHopSnapshots != true || value is null)
            return null;

        try
        {
            return JsonSerializer.SerializeToElement(value, SnapshotSerializerOptions.For(value.GetType()));
        }
        catch
        {
            return value.ToString();
        }
    }

    private async ValueTask WriteHistoryAsync(ILineageEnvelope input, ILineageSink target, CancellationToken cancellationToken)
    {
        if (options?.EmitIntermediateNodeRecords == false)
            return;

        foreach (var record in input.LineageRecords)
        {
            if (record.CorrelationId == input.CorrelationId && _written.TryAdd(record, null))
                await target.RecordAsync(record, cancellationToken).ConfigureAwait(false);
        }
    }

    private IReadOnlyList<int>? ListIndices(IReadOnlyList<int>? indices) =>
        options?.CaptureAncestryMapping == true
            ? indices
            : null;

    private LineageRecord CreateRecord(Guid correlationId, ImmutableArray<string> path, LineageOutcomeReason outcome, bool isTerminal,
        ObservedCardinality cardinality, IReadOnlyList<Guid>? contributorCorrelationIds, IReadOnlyList<int>? contributorInputIndices,
        int? inputContributorCount, int? outputEmissionCount, object? input, object? output, int? retryCount, bool truncated)
    {
        var capturesCounts = options?.CaptureObservedCardinality != false;

        return new LineageRecord(
            correlationId,
            nodeId,
            pipelineId,
            outcome,
            isTerminal,
            path,
            pipelineName,
            DateTimeOffset.UtcNow,
            retryCount,
            contributorCorrelationIds,
            contributorInputIndices,
            capturesCounts
                ? inputContributorCount
                : null,
            capturesCounts
                ? outputEmissionCount
                : null,
            cardinality,
            SnapshotValue(input, options),
            SnapshotValue(output, options),
            options?.RedactData == true
                ? null
                : output ?? input)
        {
            Truncated = truncated,
        }.Normalize();
    }
}

/// <summary>
///     Writes what a join or an aggregate reports about its inputs and outputs.
/// </summary>
internal sealed class RecordedMergeLineage(LineageRecorder recorder, LineageOutcomeReason contributed, int maxContributors)
    : MergeLineage(contributed, maxContributors)
{
    protected override LineagePacket<T> CreatePacket<T>(T output, long outputIndex, LineageContributors contributors, LineageOutcomeReason reason) =>
        recorder.Merge(output, outputIndex, contributors, reason);

    protected override ValueTask WriteEndAsync(ILineageEnvelope input, LineageOutcomeReason reason, CancellationToken cancellationToken) =>
        recorder.EndAsync(input, reason, null, reason is LineageOutcomeReason.Joined or LineageOutcomeReason.Aggregated
            ? null
            : 0, cancellationToken);
}
