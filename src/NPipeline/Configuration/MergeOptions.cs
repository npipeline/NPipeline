namespace NPipeline.Configuration;

/// <summary>
///     Options controlling how a node with several inputs buffers them. Set them with
///     <see cref="Pipeline.MergePipelineBuilderExtensions.WithMergeCapacity(Pipeline.PipelineBuilder, Graph.NodeHandle, int)" />.
/// </summary>
/// <param name="Capacity">The most items buffered across the node's inputs. Must be positive.</param>
public sealed record MergeOptions(int Capacity) : INodeOptions
{
    /// <summary>
    ///     The most items buffered across the node's inputs.
    /// </summary>
    public int Capacity { get; init => field = RequirePositive(value); } = RequirePositive(Capacity);

    private static int RequirePositive(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        return capacity;
    }
}
