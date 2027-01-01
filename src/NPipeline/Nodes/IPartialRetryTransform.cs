using NPipeline.Pipeline;

namespace NPipeline.Nodes;

/// <summary>
///     A transform that can repeat only the part of an item's work that failed. The item-retry layer calls
///     <see cref="RetryAsync" /> instead of <see cref="ITransformNode{TIn,TOut}.TransformAsync" /> for every attempt after
///     one that failed inside the node.
/// </summary>
internal interface IPartialRetryTransform<in TIn, TOut>
{
    /// <param name="item">The item being retried.</param>
    /// <param name="previousFailure">What the node's previous attempt at the item threw.</param>
    /// <param name="context">The pipeline context.</param>
    /// <param name="cancellationToken">Cancels the attempt.</param>
    ValueTask<TOut> RetryAsync(TIn item, Exception previousFailure, PipelineContext context, CancellationToken cancellationToken);
}
