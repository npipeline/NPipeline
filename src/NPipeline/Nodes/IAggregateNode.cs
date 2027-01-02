using NPipeline.Pipeline;

namespace NPipeline.Nodes;

/// <summary>
///     Identifies an aggregate node. Implement <see cref="IAggregateNode{TIn, TResult}" />, or derive from
///     <see cref="AggregateNode{TIn, TKey, TResult}" /> or <see cref="AdvancedAggregateNode{TIn, TKey, TAccumulate, TResult}" />.
/// </summary>
public interface IAggregateNode : INode
{
}

/// <summary>
///     Represents a node that aggregates a whole stream of items rather than handling each item on its own.
/// </summary>
/// <typeparam name="TIn">The type of the input items.</typeparam>
/// <typeparam name="TResult">The type of the aggregation results.</typeparam>
public interface IAggregateNode<in TIn, out TResult> : IAggregateNode
{
    /// <summary>
    ///     Aggregates an input stream.
    /// </summary>
    /// <param name="input">The items to aggregate. The stream can be read once.</param>
    /// <param name="context">The pipeline context.</param>
    /// <param name="cancellationToken">A token that is cancelled when the run is.</param>
    /// <returns>The results. Yield one item for a single total, or one for each group or window.</returns>
    IAsyncEnumerable<TResult> AggregateAsync(IAsyncEnumerable<TIn> input, PipelineContext context, CancellationToken cancellationToken);
}
