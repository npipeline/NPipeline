using System.Collections.Concurrent;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Execution.Lineage;
using NPipeline.Execution.Services;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Observability;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Plans;

/// <summary>
///     Runs the aggregates of one combination of input and output types. Holds no node or run state, so it is cached for the
///     life of the process.
/// </summary>
internal abstract class AggregateInvoker
{
    private static readonly ConcurrentDictionary<(Type Input, Type Output), AggregateInvoker> Cache = new();

    public static AggregateInvoker For(Type input, Type output) =>
        CollectibleAwareCache.GetOrAdd(Cache, (Input: input, Output: output), input.IsCollectible || output.IsCollectible, static types =>
        {
            _ = Interlocked.Increment(ref NodeInstantiationService.CompilationCount);
            return (AggregateInvoker)Activator.CreateInstance(typeof(AggregateInvoker<,>).MakeGenericType(types.Input, types.Output))!;
        });

    /// <summary>Whether a node implements the typed aggregate interface this invoker calls.</summary>
    public abstract bool CanRun(INode node);

    /// <summary>The interface a node must implement, for error messages.</summary>
    public abstract Type NodeInterface { get; }

    /// <summary>
    ///     Starts the aggregation and returns its output. When <paramref name="tracksLineage" /> is set, the output carries its
    ///     lineage if the node reports it to <paramref name="merge" />, or comes with the lineage of every input item.
    /// </summary>
    public abstract (IDataStream Output, IAsyncEnumerable<object?>? InputLineage) Run(
        INode node,
        string nodeId,
        IDataStream input,
        bool tracksLineage,
        MergeLineage? merge,
        IAutoObservabilityScope scope,
        PipelineContext context);
}

internal sealed class AggregateInvoker<TIn, TResult> : AggregateInvoker
{
    public override Type NodeInterface => typeof(IAggregateNode<TIn, TResult>);

    public override bool CanRun(INode node) => node is IAggregateNode<TIn, TResult>;

    public override (IDataStream Output, IAsyncEnumerable<object?>? InputLineage) Run(
        INode node,
        string nodeId,
        IDataStream input,
        bool tracksLineage,
        MergeLineage? merge,
        IAutoObservabilityScope scope,
        PipelineContext context)
    {
        var ct = context.CancellationToken;
        var aggregate = (IAggregateNode<TIn, TResult>)node;

        if (merge is not null)
        {
            var tracked = merge.Track(NodeTimingDataStreamWrapper.MeasureInputWait(LineageInput.Read<TIn>(input, ct), scope), ct);
            return (new DataStream<LineagePacket<TResult>>(merge.Wrap(aggregate.AggregateAsync(tracked, context, ct), ct), $"AggregateResult_{nodeId}"), null);
        }

        IAsyncEnumerable<object?>? lineage = null;
        IAsyncEnumerable<TIn> items;

        if (tracksLineage)
            (items, lineage) = LineageInput.Split(LineageInput.Read<TIn>(input, ct), ct);
        else
            items = NodeInputReader.Read<TIn>(input, ct);

        var output = aggregate.AggregateAsync(NodeTimingDataStreamWrapper.MeasureInputWait(items, scope), context, ct);
        return (new DataStream<TResult>(output, $"AggregateResult_{nodeId}"), lineage);
    }
}
