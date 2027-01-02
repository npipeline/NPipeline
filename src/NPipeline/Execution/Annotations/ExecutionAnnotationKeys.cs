namespace NPipeline.Execution.Annotations;

/// <summary>
///     Keys of the runtime annotations that a run records in <see cref="NodeExecutionScopeRegistry" />.
/// </summary>
public static class ExecutionAnnotationKeys
{
    /// <summary>
    ///     Prefix of the keys under which each fan-out node's branch metrics are recorded.
    /// </summary>
    public const string BranchMetricsPrefix = "branch.metrics::";

    /// <summary>
    ///     Gets the key under which a fan-out node's branch metrics are recorded.
    /// </summary>
    public static string BranchMetricsForNode(string nodeId) => BranchMetricsPrefix + nodeId;
}
