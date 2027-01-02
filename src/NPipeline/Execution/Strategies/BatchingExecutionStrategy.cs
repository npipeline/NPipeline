using System.Diagnostics;
using System.Runtime.CompilerServices;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Lineage;
using NPipeline.Nodes;
using NPipeline.Observability;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Strategies;

/// <summary>
///     An execution strategy that batches items based on a specified size and time window.
/// </summary>
/// <remarks>
///     <para>
///         Batching collects individual items into groups before processing. This improves efficiency
///         for operations that benefit from processing multiple items together (e.g., bulk database inserts,
///         batch API calls, statistical computations).
///     </para>
///     <para>
///         Batches are emitted when either:
///         - The batch reaches the specified <c>batchSize</c>, OR
///         - The <c>timespan</c> elapses
///         This ensures timely processing even with low throughput.
///     </para>
///     <para>
///         Designed to work with <see cref="BatchingNode{T}" />, which outputs <see cref="IReadOnlyCollection{T}" />.
///         The framework will throw an exception if used with incompatible node types.
///     </para>
/// </remarks>
/// <example>
///     <code>
/// // Create a batching node with batches of 100 items or 5-second timeout
/// var batchingNode = new BatchingNode&lt;Product&gt;(
///     batchSize: 100,
///     timespan: TimeSpan.FromSeconds(5));
/// 
/// // The batching execution strategy is configured internally
/// // Downstream nodes receive batches
/// builder.Connect(sourceNode, batchingNode);
/// builder.Connect(batchingNode, batchProcessingSink);
/// 
/// // Example bulk insert sink
/// public class BulkInsertSink : SinkNode&lt;IReadOnlyCollection&lt;Product&gt;&gt;
/// {
///     public override async Task ConsumeAsync(
///         IDataStream&lt;IReadOnlyCollection&lt;Product&gt;&gt; input,
///         PipelineContext context,
///         CancellationToken cancellationToken)
///     {
///         await foreach (var batch in input.WithCancellation(cancellationToken))
///         {
///             // Insert batch of products efficiently
///             await InsertBatchAsync(batch, cancellationToken);
///         }
///     }
/// }
/// </code>
/// </example>
public sealed class BatchingExecutionStrategy : IExecutionStrategy, IStreamExecutionStrategy, IReadsInputLazily, ILineageProvenanceStrategy
{
    private readonly TimeProvider _time;

    /// <summary>
    ///     Initializes a new instance of the <see cref="BatchingExecutionStrategy" /> class.
    /// </summary>
    /// <param name="batchSize">The maximum number of items in a batch. Must be greater than zero.</param>
    /// <param name="timespan">The maximum time to wait before emitting a batch, even if not full.</param>
    /// <exception cref="ArgumentOutOfRangeException">
    ///     Thrown when <paramref name="batchSize" /> is not greater than zero, or <paramref name="timespan" /> is negative.
    /// </exception>
    public BatchingExecutionStrategy(int batchSize, TimeSpan timespan)
        : this(batchSize, timespan, TimeProvider.System)
    {
    }

    internal BatchingExecutionStrategy(int batchSize, TimeSpan timespan, TimeProvider time)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentOutOfRangeException.ThrowIfLessThan(timespan, TimeSpan.Zero);

        BatchSize = batchSize;
        Timespan = timespan;
        _time = time;
    }

    /// <summary>
    ///     Gets the maximum number of items in a batch.
    /// </summary>
    public int BatchSize { get; }

    /// <summary>
    ///     Gets the maximum time to wait before emitting a batch, even if not full.
    /// </summary>
    public TimeSpan Timespan { get; }

    bool ILineageProvenanceStrategy.ReportsLineageProvenance(INode node) => true;

    /// <inheritdoc />
    /// <remarks>
    ///     This strategy transforms stream from individual items to collections. The output type
    ///     must be <see cref="IReadOnlyCollection{T}" /> where T is the input item type, or an
    ///     <see cref="InvalidOperationException" /> will be thrown.
    /// </remarks>
    public Task<IDataStream<TOut>> ExecuteAsync<TIn, TOut>(
        IDataStream<TIn> input,
        ITransformNode<TIn, TOut> node,
        PipelineContext context,
        string nodeId,
        CancellationToken cancellationToken)
    {
        // This strategy changes the shape of data from TIn to IReadOnlyCollection<TIn>.
        // The node using this strategy is expected to be an ITransformNode<TIn, IReadOnlyCollection<TIn>>.
        if (typeof(TOut) != typeof(IReadOnlyCollection<TIn>))
        {
            throw new InvalidOperationException(
                $"The {nameof(BatchingExecutionStrategy)} can only be used with nodes that output a collection. Expected output type: {typeof(IReadOnlyCollection<TIn>).Name}, but found {typeof(TOut).Name}.");
        }

        var observabilityScope = context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(nodeId);

        var batchedStream = BatchWithObservabilityAsync(input, BatchSize, Timespan, _time, observabilityScope, Stopwatch.GetTimestamp(),
            context.Lineage.Outcomes.GetWriter(nodeId), cancellationToken);

        // The type system is a bit tricky here. We know TOut is IReadOnlyCollection<TIn>,
        // but we need to cast it to satisfy the compiler.
        var outputPipe = new DataStream<TOut>((IAsyncEnumerable<TOut>)batchedStream);

        // Use Task.FromResult for already-completed synchronous result
        return Task.FromResult<IDataStream<TOut>>(outputPipe);
    }

    /// <summary>
    ///     Executes the batching strategy for stream transform nodes.
    /// </summary>
    public Task<IDataStream<TOut>> ExecuteAsync<TIn, TOut>(
        IDataStream<TIn> input,
        IStreamTransformNode<TIn, TOut> node,
        PipelineContext context,
        string nodeId,
        CancellationToken cancellationToken)
    {
        // This strategy changes the shape of data from TIn to IReadOnlyCollection<TIn>.
        // The node using this strategy is expected to be an IStreamTransformNode<TIn, IReadOnlyCollection<TIn>>.
        if (typeof(TOut) != typeof(IReadOnlyCollection<TIn>))
        {
            throw new InvalidOperationException(
                $"The {nameof(BatchingExecutionStrategy)} can only be used with nodes that output a collection. Expected output type: {typeof(IReadOnlyCollection<TIn>).Name}, but found {typeof(TOut).Name}.");
        }

        var observabilityScope = context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(nodeId);

        var batchedStream = BatchWithObservabilityAsync(input, BatchSize, Timespan, _time, observabilityScope, Stopwatch.GetTimestamp(),
            context.Lineage.Outcomes.GetWriter(nodeId), cancellationToken);

        // The type system is a bit tricky here. We know TOut is IReadOnlyCollection<TIn>,
        // but we need to cast it to satisfy the compiler.
        var outputPipe = new DataStream<TOut>((IAsyncEnumerable<TOut>)batchedStream);

        // Use Task.FromResult for already-completed synchronous result
        return Task.FromResult<IDataStream<TOut>>(outputPipe);
    }

    /// <summary>
    ///     Batches items with observability support.
    /// </summary>
    private static async IAsyncEnumerable<IReadOnlyCollection<T>> BatchWithObservabilityAsync<T>(
        IDataStream<T> input,
        int batchSize,
        TimeSpan timespan,
        TimeProvider time,
        IAutoObservabilityScope observabilityScope,
        long readySince,
        LineageNodeOutcomeWriter lineage,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        using var scope = observabilityScope;
        long batched = 0;

        var outputBlock = new OutputBlockTimer(scope, readySince);
        outputBlock.Stop();

        // Filling a batch is waiting for input. It is timed here rather than on the input, which is read ahead while the
        // previous batch is still downstream, so that the same time isn't counted as both input wait and output block.
        var batches = NodeTimingDataStreamWrapper.WrapInputWait(
            new DataStream<IReadOnlyCollection<T>>(Observe(input, scope, cancellationToken).BatchAsync(batchSize, timespan, time, cancellationToken)),
            scope);

        await foreach (var batch in batches.WithCancellation(cancellationToken).ConfigureAwait(false))
        {
            scope.IncrementEmitted();

            // Every item read goes into exactly one batch, in the order it was read.
            lineage.ReportMergedOutput(batched, batch.Count);
            batched += batch.Count;
            outputBlock.Start();
            yield return batch;
            outputBlock.Stop();
        }
    }

    /// <summary>
    ///     Counts processed items and records input failures.
    /// </summary>
    /// <remarks>
    ///     A try/catch cannot contain a yield, so the enumerator is driven by hand.
    /// </remarks>
    private static async IAsyncEnumerable<T> Observe<T>(
        IAsyncEnumerable<T> source,
        IAutoObservabilityScope scope,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var enumerator = source.GetAsyncEnumerator(cancellationToken);

        try
        {
            while (true)
            {
                bool hasItem;

                try
                {
                    hasItem = await enumerator.MoveNextAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
                {
                    // A cancellation of our own token (caller cancelled, or the consumer left) is not a node failure.
                    scope.RecordFailure(ex);
                    throw;
                }

                if (!hasItem)
                    yield break;

                scope.IncrementProcessed();
                yield return enumerator.Current;
            }
        }
        finally
        {
            await enumerator.DisposeAsync().ConfigureAwait(false);
        }
    }
}
