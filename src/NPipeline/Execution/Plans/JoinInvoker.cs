using System.Collections.Concurrent;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Execution.Lineage;
using NPipeline.Execution.Services;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Nodes.Internal;
using NPipeline.Observability;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Plans;

/// <summary>
///     Runs the joins of one combination of input and output types. Holds no node or run state, so it is cached for the life
///     of the process.
/// </summary>
internal abstract class JoinInvoker
{
    private static readonly ConcurrentDictionary<(Type Left, Type Right, Type Output), JoinInvoker> Cache = new();

    public static JoinInvoker For(Type left, Type right, Type output) =>
        CollectibleAwareCache.GetOrAdd(Cache, (Left: left, Right: right, Output: output), left.IsCollectible || right.IsCollectible || output.IsCollectible,
            static types =>
            {
                _ = Interlocked.Increment(ref NodeInstantiationService.CompilationCount);
                return (JoinInvoker)Activator.CreateInstance(typeof(JoinInvoker<,,>).MakeGenericType(types.Left, types.Right, types.Output))!;
            });

    /// <summary>Whether a node implements the typed join interface this invoker calls.</summary>
    public abstract bool CanRun(INode node);

    /// <summary>The interface a node must implement, for error messages.</summary>
    public abstract Type NodeInterface { get; }

    /// <summary>
    ///     Starts the join and returns its output. When <paramref name="tracksLineage" /> is set, the output carries its lineage
    ///     if the node reports it to <paramref name="merge" />, or comes with the lineage of every input item.
    /// </summary>
    public abstract (IDataStream Output, IAsyncEnumerable<object?>? InputLineage) Run(
        INode node,
        string nodeId,
        IReadOnlyList<IDataStream> left,
        IReadOnlyList<IDataStream> right,
        int? mergeCapacity,
        bool tracksLineage,
        MergeLineage? merge,
        IAutoObservabilityScope scope,
        PipelineContext context);
}

internal sealed class JoinInvoker<TIn1, TIn2, TOut> : JoinInvoker
{
    public override Type NodeInterface => typeof(IJoinNode<TIn1, TIn2, TOut>);

    public override bool CanRun(INode node) => node is IJoinNode<TIn1, TIn2, TOut>;

    public override (IDataStream Output, IAsyncEnumerable<object?>? InputLineage) Run(
        INode node,
        string nodeId,
        IReadOnlyList<IDataStream> left,
        IReadOnlyList<IDataStream> right,
        int? mergeCapacity,
        bool tracksLineage,
        MergeLineage? merge,
        IAutoObservabilityScope scope,
        PipelineContext context)
    {
        var ct = context.CancellationToken;
        IAsyncEnumerable<object?>? lineage = null;
        IAsyncEnumerable<TOut> output;

        if (node is IInterleavedJoinNode<TIn1, TIn2, TOut> interleaved)
        {
            if (merge is not null)
            {
                var tracked = merge.Track(NodeTimingDataStreamWrapper.MeasureInputWait(InterleaveTracked(left, right, mergeCapacity, ct), scope), ct);
                return (new DataStream<LineagePacket<TOut>>(merge.Wrap(interleaved.JoinInterleavedAsync(tracked, context, ct), ct), $"JoinResult_{nodeId}"), null);
            }

            IAsyncEnumerable<JoinInput<TIn1, TIn2>> input;

            if (tracksLineage)
                (input, lineage) = LineageInput.Split(InterleaveTracked(left, right, mergeCapacity, ct), ct);
            else
                input = Interleave(left, right, mergeCapacity, ct);

            output = interleaved.JoinInterleavedAsync(NodeTimingDataStreamWrapper.MeasureInputWait(input, scope), context, ct);
        }
        else
        {
            IAsyncEnumerable<TIn1> leftInput;
            IAsyncEnumerable<TIn2> rightInput;

            if (tracksLineage)
                (leftInput, rightInput, lineage) = LineageInput.SplitSides(InterleaveTracked(left, right, mergeCapacity, ct), ct);
            else
                (leftInput, rightInput) = (Combine<TIn1>(left, mergeCapacity, ct), Combine<TIn2>(right, mergeCapacity, ct));

            (leftInput, rightInput) = NodeTimingDataStreamWrapper.MeasureInputWait(leftInput, rightInput, scope);
            output = ((IJoinNode<TIn1, TIn2, TOut>)node).JoinAsync(leftInput, rightInput, context, ct);
        }

        return (new DataStream<TOut>(output, $"JoinResult_{nodeId}"), lineage);
    }

    private static IAsyncEnumerable<T> Combine<T>(IReadOnlyList<IDataStream> streams, int? capacity, CancellationToken ct) =>
        streams.Count == 1
            ? NodeInputReader.Read<T>(streams[0], ct)
            : StreamInterleaver.Interleave([.. streams.Select(stream => NodeInputReader.Read<T>(stream, ct))], capacity, ct);

    private static IAsyncEnumerable<JoinInput<TIn1, TIn2>> Interleave(
        IReadOnlyList<IDataStream> left,
        IReadOnlyList<IDataStream> right,
        int? capacity,
        CancellationToken ct) =>
        StreamInterleaver.Interleave(
        [
            .. left.Select(stream => InterleavedSource<JoinInput<TIn1, TIn2>>.Create<TIn1, JoinInput.LeftInput<TIn1, TIn2>>(
                NodeInputReader.Read<TIn1>(stream, ct))),
            .. right.Select(stream => InterleavedSource<JoinInput<TIn1, TIn2>>.Create<TIn2, JoinInput.RightInput<TIn1, TIn2>>(
                NodeInputReader.Read<TIn2>(stream, ct))),
        ], capacity, ct);

    private static IAsyncEnumerable<TrackedItem<JoinInput<TIn1, TIn2>>> InterleaveTracked(
        IReadOnlyList<IDataStream> left,
        IReadOnlyList<IDataStream> right,
        int? capacity,
        CancellationToken ct) =>
        StreamInterleaver.Interleave(
        [
            .. left.Select(stream => InterleavedSource<TrackedItem<JoinInput<TIn1, TIn2>>>.Create<TrackedItem<TIn1>, TrackedLeft>(
                LineageInput.Read<TIn1>(stream, ct))),
            .. right.Select(stream => InterleavedSource<TrackedItem<JoinInput<TIn1, TIn2>>>.Create<TrackedItem<TIn2>, TrackedRight>(
                LineageInput.Read<TIn2>(stream, ct))),
        ], capacity, ct);

    private readonly struct TrackedLeft : IItemProjection<TrackedItem<TIn1>, TrackedItem<JoinInput<TIn1, TIn2>>>
    {
        public static TrackedItem<JoinInput<TIn1, TIn2>> Project(TrackedItem<TIn1> item) =>
            new(JoinInput<TIn1, TIn2>.FromLeft(item.Item), item.Lineage);
    }

    private readonly struct TrackedRight : IItemProjection<TrackedItem<TIn2>, TrackedItem<JoinInput<TIn1, TIn2>>>
    {
        public static TrackedItem<JoinInput<TIn1, TIn2>> Project(TrackedItem<TIn2> item) =>
            new(JoinInput<TIn1, TIn2>.FromRight(item.Item), item.Lineage);
    }
}
