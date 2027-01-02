using NPipeline.Configuration;
using NPipeline.Graph;
using NPipeline.Pipeline;

namespace NPipeline.DataFlow.Branching;

/// <summary>
///     Options controlling how a node that feeds several downstream nodes buffers its output. Each downstream edge has its
///     own buffer, and a full one holds the node back until its reader catches up.
/// </summary>
/// <remarks>
///     <para>
///         A node without these options buffers up to <see cref="DefaultPerSubscriberBufferCapacity" /> items per edge, or the
///         pipeline's own default, set with <see cref="BranchingPipelineBuilderExtensions.WithGlobalBranchOptions" />. Neither
///         default is applied where it could hang the run: if a node downstream may leave one edge unread while it waits for
///         another (<see cref="Execution.MergeType.Concatenate" />, a custom merge, or a node that reads its whole input before
///         it returns), the buffers stay unbounded and the run logs a warning.
///     </para>
///     <para>
///         Options set for one node with
///         <see cref="BranchingPipelineBuilderExtensions.WithBranchOptions(PipelineBuilder, NodeHandle, BranchOptions)" /> are
///         always applied as given.
///     </para>
/// </remarks>
/// <param name="PerSubscriberBufferCapacity">
///     The most items buffered for each downstream edge. Must be positive. Null means unbounded.
/// </param>
public sealed record BranchOptions(int? PerSubscriberBufferCapacity = BranchOptions.DefaultPerSubscriberBufferCapacity) : INodeOptions
{
    /// <summary>
    ///     The number of items buffered for each downstream edge when nothing is configured.
    /// </summary>
    public const int DefaultPerSubscriberBufferCapacity = 1_024;

    /// <summary>
    ///     The most items buffered for each downstream edge. Null means unbounded.
    /// </summary>
    public int? PerSubscriberBufferCapacity { get; init => field = RequirePositive(value); } = RequirePositive(PerSubscriberBufferCapacity);

    private static int? RequirePositive(int? capacity)
    {
        if (capacity is { } value)
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(value, nameof(PerSubscriberBufferCapacity));

        return capacity;
    }
}

/// <summary>
///     Extension methods for configuring branching options in pipeline builders.
/// </summary>
public static class BranchingPipelineBuilderExtensions
{
    /// <summary>
    ///     Applies branch options for a node whose output is consumed by multiple downstream nodes.
    /// </summary>
    /// <param name="builder">The pipeline builder to configure.</param>
    /// <param name="handle">The node to apply branching options to.</param>
    /// <param name="options">The branching options to apply.</param>
    /// <returns>The configured pipeline builder for method chaining.</returns>
    public static PipelineBuilder WithBranchOptions(this PipelineBuilder builder, NodeHandle handle, BranchOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.SetNodeOptions(handle, options);
    }

    /// <summary>
    ///     Applies branch options for a node whose output is consumed by multiple downstream nodes.
    /// </summary>
    /// <param name="builder">The pipeline builder to configure.</param>
    /// <param name="nodeId">The id of the node to apply branching options to.</param>
    /// <param name="options">The branching options to apply.</param>
    /// <returns>The configured pipeline builder for method chaining.</returns>
    public static PipelineBuilder WithBranchOptions(this PipelineBuilder builder, string nodeId, BranchOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.SetNodeOptions(nodeId, options);
    }

    /// <summary>
    ///     Applies branch options to every node whose output is consumed by multiple downstream nodes, unless the node has its
    ///     own. They are not applied where a bounded buffer could hang the run. See <see cref="BranchOptions" />.
    /// </summary>
    /// <param name="builder">The pipeline builder to configure.</param>
    /// <param name="options">The branching options to apply.</param>
    /// <returns>The configured pipeline builder for method chaining.</returns>
    public static PipelineBuilder WithGlobalBranchOptions(this PipelineBuilder builder, BranchOptions options)
    {
        ArgumentNullException.ThrowIfNull(builder);
        return builder.SetDefaultNodeOptions(options);
    }
}
