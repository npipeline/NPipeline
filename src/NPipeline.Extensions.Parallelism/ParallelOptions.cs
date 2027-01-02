using NPipeline.Configuration;
using NPipeline.Graph;
using NPipeline.Graph.Validation;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Parallelism;

/// <summary>
///     Policy applied when the parallel input queue reaches its capacity.
/// </summary>
public enum BoundedQueuePolicy
{
    /// <summary>
    ///     Blocks the producer when the queue is full until space becomes available.
    /// </summary>
    Block = 0,

    /// <summary>
    ///     Drops the newest item when the queue is full to make space for incoming items.
    /// </summary>
    DropNewest = 1,

    /// <summary>
    ///     Drops the oldest item when the queue is full to make space for incoming items.
    /// </summary>
    DropOldest = 2,
}

/// <summary>
///     Configuration options for <see cref="ParallelExecutionStrategy" /> per node.
/// </summary>
/// <param name="MaxDegreeOfParallelism">Overrides the maximum degree of parallelism (defaults to Environment.ProcessorCount when null).</param>
/// <param name="MaxQueueLength">
///     Optional bounded input queue length for backpressure control. When null, input enumeration can run ahead (bounded only by
///     upstream).
/// </param>
/// <param name="QueuePolicy">Behavior when the input queue is full (only applies when <see cref="MaxQueueLength" /> is set).</param>
/// <param name="OutputBufferCapacity">
///     Optional maximum number of processed results allowed to queue ahead of downstream consumption when using the Block policy.
///     When specified, the strategy uses an internal bounded channel to throttle workers, restoring end-to-end backpressure. Null means unbounded output buffering
///     (default).
/// </param>
/// <param name="PreserveOrdering">
///     When true (default), the blocking execution path preserves input ordering in its output via a reorder buffer. When false, results are
///     emitted in completion order, which increases throughput. Note: drop-policy paths are inherently unordered.
/// </param>
/// <param name="MetricsInterval">
///     The interval at which metrics are emitted for parallel execution. Defaults to 1 second.
/// </param>
/// <param name="EnableInputWaitTiming">
///     When true, wraps the input stream to attribute upstream wait time to the node's input-wait timing bucket.
///     Defaults to false for parallel execution because the measured wait is dominated by internal channel backpressure
///     rather than upstream node latency, and the per-item timestamp overhead reduces throughput.
/// </param>
public sealed record ParallelOptions(
    int? MaxDegreeOfParallelism = null,
    int? MaxQueueLength = null,
    BoundedQueuePolicy QueuePolicy = BoundedQueuePolicy.Block,
    int? OutputBufferCapacity = null,
    bool PreserveOrdering = true,
    TimeSpan? MetricsInterval = null,
    bool EnableInputWaitTiming = false) : INodeOptions
{
    /// <summary>
    ///     Gets the effective metrics interval, defaulting to 1 second if not specified.
    /// </summary>
    public TimeSpan EffectiveMetricsInterval => MetricsInterval ?? TimeSpan.FromSeconds(1);

    /// <inheritdoc />
    public IEnumerable<ValidationIssue> Validate(NodeDefinition node)
    {
        ArgumentNullException.ThrowIfNull(node);

        if (MaxQueueLength is null && MaxDegreeOfParallelism > 4)
        {
            yield return Warning(
                $"Node '{node.Name}' has high parallelism ({MaxDegreeOfParallelism}) but no queue limit (MaxQueueLength is null). " +
                "This could cause unbounded memory growth if the upstream producer is faster than this node can process. " +
                "Consider setting MaxQueueLength to prevent memory issues.");
        }

        if (PreserveOrdering && MaxDegreeOfParallelism > 8)
        {
            yield return Warning(
                $"Node '{node.Name}' preserves ordering with high parallelism ({MaxDegreeOfParallelism}). " +
                "This may cause significant output buffering and latency as items must be reordered. " +
                "If ordering is not critical, consider .AllowUnorderedOutput() to improve throughput.");
        }

        if (QueuePolicy is BoundedQueuePolicy.DropOldest or BoundedQueuePolicy.DropNewest && MaxQueueLength is null)
        {
            yield return Warning(
                $"Node '{node.Name}' uses drop queue policy ({QueuePolicy}) but MaxQueueLength is not set. " +
                "The drop policy will have no effect without a bounded queue. " +
                "Either set MaxQueueLength or use BoundedQueuePolicy.Block (the default).");
        }

        if (MaxDegreeOfParallelism > Environment.ProcessorCount * 4)
        {
            yield return Warning(
                $"Node '{node.Name}' has very high parallelism ({MaxDegreeOfParallelism}), " +
                $"which is {(double)MaxDegreeOfParallelism.Value / Environment.ProcessorCount:F1}x the processor count. " +
                "This may indicate an error in configuration or be intentional for I/O-bound workloads. " +
                "Verify this is the intended parallelism level.");
        }

        static ValidationIssue Warning(string message) => new(ValidationSeverity.Warning, message, "Parallelism");
    }
}

/// <summary>
///     Extension methods for configuring parallel execution options on pipeline nodes.
/// </summary>
public static class ParallelPipelineBuilderExtensions
{
    /// <summary>
    ///     Attaches parallel execution options to a transform node. These are consumed when the node's execution strategy is
    ///     <see cref="ParallelExecutionStrategy" />.
    /// </summary>
    /// <param name="builder">The pipeline builder to configure.</param>
    /// <param name="handle">The handle of the node to configure with parallel options.</param>
    /// <param name="options">The parallel execution options to apply to the node.</param>
    /// <returns>The pipeline builder for method chaining.</returns>
    public static PipelineBuilder WithParallelOptions(this PipelineBuilder builder, NodeHandle handle, ParallelOptions options)
    {
        builder.SetNodeOptions(handle, options);
        return builder;
    }
}
