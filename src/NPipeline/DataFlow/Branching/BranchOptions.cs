using NPipeline.Execution.Annotations;
using NPipeline.Pipeline;

namespace NPipeline.DataFlow.Branching;

/// <summary>
///     Options controlling how a node that feeds several downstream nodes buffers its output. Each downstream edge has its
///     own buffer, and a full one holds the node back until its reader catches up.
/// </summary>
/// <remarks>
///     <para>
///         A node without these options buffers up to <see cref="DefaultPerSubscriberBufferCapacity" /> items per edge, or the
///         pipeline's own default, set with
///         <c>builder.SetGlobalAnnotation(ExecutionAnnotationKeys.GlobalBranchingCapacityKey, capacity)</c>. A pipeline default of
///         zero means unbounded. Neither default is applied where it could hang the run: if a node downstream may leave one
///         edge unread while it waits for another (<see cref="Execution.MergeType.Concatenate" />, a custom merge, or a node that
///         reads its whole input before it returns), the buffers stay unbounded and the run logs a warning.
///     </para>
///     <para>
///         Options set for one node with <see cref="BranchingPipelineBuilderExtensions.WithBranchOptions" /> are always applied
///         as given.
///     </para>
/// </remarks>
/// <param name="PerSubscriberBufferCapacity">The most items buffered for each downstream edge. Null means unbounded.</param>
public sealed record BranchOptions(int? PerSubscriberBufferCapacity = BranchOptions.DefaultPerSubscriberBufferCapacity)
{
    /// <summary>
    ///     The number of items buffered for each downstream edge when nothing is configured.
    /// </summary>
    public const int DefaultPerSubscriberBufferCapacity = 1_024;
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
    /// <param name="nodeId">The ID of the node to apply branching options to.</param>
    /// <param name="options">The branching options to apply.</param>
    /// <returns>The configured pipeline builder for method chaining.</returns>
    public static PipelineBuilder WithBranchOptions(this PipelineBuilder builder, string nodeId, BranchOptions options)
    {
        // Re-use execution annotations bag for branch metadata with distinct key prefix
        builder.SetNodeExecutionOption(ExecutionAnnotationKeys.BranchOptionsForNode(nodeId), options);
        return builder;
    }
}
