using NPipeline.Pipeline;

namespace NPipeline.Nodes;

/// <summary>
///     Identifies a join node. Implement <see cref="IJoinNode{TIn1, TIn2, TOut}" />, or derive from
///     <see cref="KeyedJoinNode{TKey, TIn1, TIn2, TOut}" /> or <see cref="TimeWindowedJoinNode{TKey, TIn1, TIn2, TOut}" />.
/// </summary>
public interface IJoinNode : INode
{
}

/// <summary>
///     Represents a node that joins two typed input streams into one output stream.
/// </summary>
/// <typeparam name="TIn1">The type of the items on the left input.</typeparam>
/// <typeparam name="TIn2">The type of the items on the right input.</typeparam>
/// <typeparam name="TOut">The type of the joined items.</typeparam>
/// <example>
///     A join that loads its right input into memory, then streams the left one past it:
///     <code>
/// public sealed class PriceJoin : IJoinNode&lt;Order, Price, PricedOrder&gt;
/// {
///     public async IAsyncEnumerable&lt;PricedOrder&gt; JoinAsync(
///         IAsyncEnumerable&lt;Order&gt; left,
///         IAsyncEnumerable&lt;Price&gt; right,
///         PipelineContext context,
///         [EnumeratorCancellation] CancellationToken cancellationToken)
///     {
///         var prices = new Dictionary&lt;string, Price&gt;();
/// 
///         await foreach (var price in right.WithCancellation(cancellationToken))
///             prices[price.Sku] = price;
/// 
///         await foreach (var order in left.WithCancellation(cancellationToken))
///             yield return new PricedOrder(order, prices[order.Sku]);
///     }
/// 
///     public ValueTask DisposeAsync() =&gt; ValueTask.CompletedTask;
/// }
/// </code>
/// </example>
public interface IJoinNode<in TIn1, in TIn2, out TOut> : IJoinNode
{
    /// <summary>
    ///     Joins two input streams.
    /// </summary>
    /// <remarks>
    ///     Each input can be read once. Reading one input to its end before the other is fine when the first one ends. If
    ///     both can be live, read them together with <see cref="JoinInput.Interleave{TIn1, TIn2}" />.
    /// </remarks>
    /// <param name="left">The left input.</param>
    /// <param name="right">The right input.</param>
    /// <param name="context">The pipeline context.</param>
    /// <param name="cancellationToken">A token that is cancelled when the run is.</param>
    /// <returns>The joined items.</returns>
    IAsyncEnumerable<TOut> JoinAsync(
        IAsyncEnumerable<TIn1> left,
        IAsyncEnumerable<TIn2> right,
        PipelineContext context,
        CancellationToken cancellationToken);
}
