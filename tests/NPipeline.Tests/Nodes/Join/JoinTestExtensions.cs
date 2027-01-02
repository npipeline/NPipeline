using NPipeline.Nodes;
using NPipeline.Nodes.Internal;
using NPipeline.Pipeline;

namespace NPipeline.Tests.Nodes.Join;

internal static class JoinTestExtensions
{
    /// <summary>
    ///     Runs a join on items that arrive in exactly the order given, each on the input whose type it has.
    /// </summary>
    public static IAsyncEnumerable<TOut> JoinInOrder<TIn1, TIn2, TOut>(
        this IJoinNode<TIn1, TIn2, TOut> node,
        IAsyncEnumerable<object?> items,
        PipelineContext? context = null,
        CancellationToken cancellationToken = default) =>
        ((IInterleavedJoinNode<TIn1, TIn2, TOut>)node).JoinInterleavedAsync(
            TagAsync<TIn1, TIn2>(items), context ?? PipelineContext.CreateDefault(), cancellationToken);

    private static async IAsyncEnumerable<JoinInput<TIn1, TIn2>> TagAsync<TIn1, TIn2>(IAsyncEnumerable<object?> items)
    {
        await foreach (var item in items)
        {
            yield return item is TIn2 right
                ? JoinInput<TIn1, TIn2>.FromRight(right)
                : JoinInput<TIn1, TIn2>.FromLeft((TIn1)item!);
        }
    }
}
