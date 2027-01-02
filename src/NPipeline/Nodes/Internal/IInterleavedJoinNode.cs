using NPipeline.Pipeline;

namespace NPipeline.Nodes.Internal;

/// <summary>
///     A join that reads both inputs as one tagged stream, in arrival order. The executor merges the inputs for it, so the
///     node's merge capacity applies and the time spent waiting for input is measured once.
/// </summary>
internal interface IInterleavedJoinNode<TIn1, TIn2, out TOut>
{
    IAsyncEnumerable<TOut> JoinInterleavedAsync(IAsyncEnumerable<JoinInput<TIn1, TIn2>> input, PipelineContext context,
        CancellationToken cancellationToken);
}
