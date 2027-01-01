using NPipeline.Pipeline;

namespace NPipeline.ErrorHandling;

/// <summary>
///     Tells the node a failure came from apart from the node deciding what to do about it.
/// </summary>
/// <remarks>
///     They differ when a composite node's sub-pipeline fails: the failure comes from a node of the sub-pipeline, which the
///     innermost <see cref="NodeExecutionException" /> in the chain names, and the decision is the composite's.
/// </remarks>
public static class FailureAttributionResolver
{
    /// <summary>
    ///     Builds a <see cref="NodeFailureAttribution" /> from the exception and pipeline context.
    /// </summary>
    /// <param name="exception">The exception to inspect for origin information.</param>
    /// <param name="context">The active pipeline context.</param>
    /// <param name="decisionNodeId">The node id where the error handling decision is being made.</param>
    /// <param name="retryCount">The current retry count.</param>
    /// <param name="correlationId">An optional item-level correlation identifier.</param>
    /// <returns>A fully populated <see cref="NodeFailureAttribution" />.</returns>
    public static NodeFailureAttribution Resolve(
        Exception exception,
        PipelineContext context,
        string decisionNodeId,
        int retryCount,
        Guid? correlationId = null)
    {
        var nodeFailure = FindInnermostNodeFailure(exception);
        var originNodeId = nodeFailure?.NodeId ?? context.NodeEnvironment.FailureOrigins.Find(exception) ?? decisionNodeId;

        return new NodeFailureAttribution(
            originNodeId,
            decisionNodeId,
            nodeFailure?.PipelineId ?? context.RunIdentity.PipelineId,
            context.RunIdentity.PipelineId,
            context.RunIdentity.RunId == Guid.Empty
                ? null
                : context.RunIdentity.RunId,
            correlationId,
            retryCount);
    }

    private static NodeExecutionException? FindInnermostNodeFailure(Exception exception)
    {
        NodeExecutionException? innermost = null;

        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is NodeExecutionException nodeFailure)
                innermost = nodeFailure;
        }

        return innermost;
    }
}
