using System.Runtime.CompilerServices;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.Windowing;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Lineage;

/// <summary>
///     One item a join or an aggregate read, and the lineage it arrived with.
/// </summary>
internal sealed class MergeInput(ILineageEnvelope? envelope, long index)
{
    public ILineageEnvelope? Envelope { get; } = envelope;

    /// <summary>Gets the item's index in the node's input, in the order the items arrived.</summary>
    public long Index { get; } = index;

    /// <summary>Gets whether the item's lineage has ended: it is part of an output, or it never will be.</summary>
    public bool HasEnded { get; internal set; }

    /// <summary>
    ///     Gets or sets how many windows still hold the item. One that matched in none of them ends with the last.
    /// </summary>
    public int OpenWindows { get; set; }
}

/// <summary>
///     Follows lineage through one run of a join or an aggregate: which inputs each output was made from, and where each
///     input ended.
/// </summary>
/// <remarks>
///     <para>
///         The node reports as it works. It takes the item it is handling from <see cref="Current" />, calls
///         <c>ReportOutput</c> just before it yields an output, and <see cref="ReportEnd" /> for an item that will be part
///         of none.
///     </para>
///     <para>
///         Input is read, reported on and wrapped in one flow of control: the node pulls each item through
///         <see cref="Track{T}" /> while <see cref="Wrap{T}" /> pulls the node. So nothing here is synchronized, no item is
///         buffered, and an output's report is always the one waiting when the output arrives. A node that reads its input
///         from another thread, or yields outputs it did not report, must not claim <see cref="ILineageMergeNode" />.
///     </para>
/// </remarks>
internal abstract class MergeLineage(LineageOutcomeReason contributed, int maxContributorsPerRecord)
{
    private readonly Queue<(ILineageEnvelope Input, LineageOutcomeReason Reason)> _ended = new();
    private LineageContributors? _output;

    /// <summary>Gets the item the node is handling.</summary>
    public MergeInput Current { get; private set; } = new(null, -1);

    /// <summary>
    ///     Gets the lineage of the run of <paramref name="node" /> in progress, or null when there is none to report.
    /// </summary>
    public static MergeLineage? For(INode node, PipelineContext context) =>
        context.NodeEnvironment.TryGetNodeId(node, out var nodeId)
            ? context.Lineage.Outcomes.GetMerge(nodeId)
            : null;

    public LineageContributors CreateContributors() => new(maxContributorsPerRecord);

    /// <summary>
    ///     Returns the items of a node's input, making each one <see cref="Current" /> while the node handles it.
    /// </summary>
    public async IAsyncEnumerable<T> Track<T>(IAsyncEnumerable<TrackedItem<T>> input,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        long index = 0;

        await foreach (var (item, lineage) in input.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            Current = new MergeInput(lineage as ILineageEnvelope, index++);
            yield return item;
            await WriteEndedAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     Gives each output of the node the lineage the node reported for it.
    /// </summary>
    public async IAsyncEnumerable<LineagePacket<T>> Wrap<T>(IAsyncEnumerable<T> output,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        long index = 0;

        await foreach (var item in output.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            await WriteEndedAsync(cancellationToken).ConfigureAwait(false);

            var contributors = _output ?? CreateContributors();
            _output = null;
            yield return CreatePacket(item, index++, contributors, contributed);
        }

        await WriteEndedAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Reports that the output about to be yielded was made from <paramref name="contributors" />, whose own lineage was
    ///     ended as they were added.
    /// </summary>
    public void ReportOutput(LineageContributors contributors) => _output = contributors;

    /// <summary>
    ///     Reports that the output about to be yielded was made from one input alone.
    /// </summary>
    public void ReportOutput(MergeInput input)
    {
        var contributors = CreateContributors();
        Contribute(contributors, input);
        _output = contributors;
    }

    /// <summary>
    ///     Reports that the output about to be yielded was made from a matching pair.
    /// </summary>
    public void ReportOutput(MergeInput left, MergeInput right)
    {
        var contributors = CreateContributors();
        Contribute(contributors, left);
        Contribute(contributors, right);
        _output = contributors;
    }

    /// <summary>
    ///     Adds an input to an output that is still being put together, which is where the input's lineage ends.
    /// </summary>
    public void Contribute(LineageContributors contributors, MergeInput input)
    {
        contributors.Add(input.Envelope, input.Index);
        ReportEnd(input, contributed);
    }

    /// <summary>
    ///     Reports that an input is finished with. Ignored when its lineage has ended already, so an input that is part of
    ///     several outputs ends once.
    /// </summary>
    public void ReportEnd(MergeInput input, LineageOutcomeReason reason = LineageOutcomeReason.ConsumedWithoutEmission)
    {
        if (input.HasEnded)
            return;

        input.HasEnded = true;

        if (input.Envelope is { Collect: true } envelope)
            _ended.Enqueue((envelope, reason));
    }

    protected abstract LineagePacket<T> CreatePacket<T>(T output, long outputIndex, LineageContributors contributors, LineageOutcomeReason reason);

    protected abstract ValueTask WriteEndAsync(ILineageEnvelope input, LineageOutcomeReason reason, CancellationToken cancellationToken);

    private async ValueTask WriteEndedAsync(CancellationToken cancellationToken)
    {
        while (_ended.TryDequeue(out var ended))
            await WriteEndAsync(ended.Input, ended.Reason, cancellationToken).ConfigureAwait(false);
    }
}

/// <summary>
///     The contributors of each group an aggregate has open.
/// </summary>
internal sealed class GroupLineage<TKey>(MergeLineage lineage) where TKey : notnull
{
    private readonly Dictionary<(IWindow Window, TKey Key), LineageContributors> _groups = [];

    /// <summary>Adds the item being handled to a group.</summary>
    public void Contribute(IWindow window, TKey key)
    {
        if (!_groups.TryGetValue((window, key), out var contributors))
            _groups[(window, key)] = contributors = lineage.CreateContributors();

        lineage.Contribute(contributors, lineage.Current);
    }

    /// <summary>Reports that the output about to be yielded is the result of a group.</summary>
    public void ReportOutput(IWindow window, TKey key)
    {
        if (_groups.Remove((window, key), out var contributors))
            lineage.ReportOutput(contributors);
    }

    /// <summary>Reports that the item being handled was too late for every group.</summary>
    public void ReportLate() => lineage.ReportEnd(lineage.Current);
}

/// <summary>
///     A join or an aggregate that reports to <see cref="MergeLineage" /> which inputs each of its outputs was made from.
/// </summary>
internal interface ILineageMergeNode : INode
{
    /// <summary>
    ///     Gets whether this instance reports. False for a subclass that replaces how the outputs are produced, because its
    ///     outputs are no longer the ones reported.
    /// </summary>
    bool ReportsLineage { get; }
}

/// <summary>
///     The parts of a lineage module that write the lineage of a join's or an aggregate's inputs where it ends, which
///     <see cref="ILineage" /> has no sink for.
/// </summary>
internal interface IMergeLineageModule
{
    /// <summary>
    ///     Starts following lineage through one run of a node that reports it.
    /// </summary>
    /// <param name="nodeId">The node's id.</param>
    /// <param name="pipelineId">The pipeline's id.</param>
    /// <param name="pipelineName">The pipeline's name.</param>
    /// <param name="options">The lineage options, or null for the defaults.</param>
    /// <param name="contributed">The outcome of an input that is part of an output: joined or aggregated.</param>
    /// <param name="sink">Where the lineage of the inputs is written, or null to discard it.</param>
    MergeLineage BeginMerge(string nodeId, Guid pipelineId, string? pipelineName, LineageOptions? options, LineageOutcomeReason contributed,
        ILineageSink? sink);

    /// <summary>
    ///     As <see cref="ILineage.WrapNodeOutputFromInputLineage" />, for a node that does not report, and writes the lineage
    ///     of its inputs to <paramref name="sink" />.
    /// </summary>
    IDataStream WrapMergedOutput(IDataStream output, IAsyncEnumerable<object?> inputLineage, string nodeId, Guid pipelineId, string? pipelineName,
        LineageOptions? options, LineageOutcomeReason contributed, Type? lineageMapperType, ILineageSink? sink, CancellationToken cancellationToken);
}
