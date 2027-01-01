using System.Runtime.CompilerServices;
using NPipeline.DataFlow;
using NPipeline.Execution;
using NPipeline.Execution.Strategies;
using NPipeline.Pipeline;

namespace NPipeline.Nodes;

/// <summary>
///     A transform node that batches incoming items into collections based on size or time.
///     This node works in conjunction with the <see cref="BatchingExecutionStrategy" />.
/// </summary>
/// <typeparam name="T">The type of items to batch.</typeparam>
public sealed class BatchingNode<T> : IStreamTransformNode<T, IReadOnlyCollection<T>>, IExecutionStrategyProvider
{
    private readonly int _batchSize;
    private readonly TimeProvider _time;
    private readonly TimeSpan _timespan;

    /// <summary>
    ///     Initializes a new instance of the <see cref="BatchingNode{T}" /> class.
    /// </summary>
    /// <param name="batchSize">The maximum number of items in a batch. Must be greater than zero.</param>
    /// <param name="timespan">The maximum time to wait before emitting a batch, even if not full.</param>
    public BatchingNode(int batchSize, TimeSpan timespan)
        : this(batchSize, timespan, TimeProvider.System)
    {
    }

    internal BatchingNode(int batchSize, TimeSpan timespan, TimeProvider time)
    {
        _batchSize = batchSize;
        _timespan = timespan;
        _time = time;
        DefaultExecutionStrategy = new BatchingExecutionStrategy(batchSize, timespan, time);
    }

    /// <inheritdoc />
    public IExecutionStrategy DefaultExecutionStrategy { get; }

    /// <summary>
    ///     Transforms an input stream of items into batches of items asynchronously.
    /// </summary>
    /// <param name="items">The input stream of items to batch.</param>
    /// <param name="context">The pipeline context.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>The output stream of batched items.</returns>
    public async IAsyncEnumerable<IReadOnlyCollection<T>> TransformAsync(
        IAsyncEnumerable<T> items,
        PipelineContext context,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        // Delegate to the BatchAsync extension method for the actual batching logic
        await foreach (var batch in items.BatchAsync(_batchSize, _timespan, _time, cancellationToken).ConfigureAwait(false))
        {
            yield return batch;
        }
    }
}
