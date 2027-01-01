namespace NPipeline.Pipeline;

/// <summary>
///     Well-known keys for PipelineContext.Items dictionary.
///     Use these constants for user/extension data and runtime annotation keys that remain string-indexed.
/// </summary>
/// <remarks>
///     <para>
///         Framework-managed execution state (retry options and delay strategy, circuit breaker manager, lineage
///         sinks, node status, state manager and stateful registry) lives on strongly-typed
///         <see cref="PipelineContext" /> members and its sub-contexts. The framework writes nothing to
///         <see cref="PipelineContext.Items" /> or <see cref="PipelineContext.Properties" />: those are yours, and
///         the keys below are hooks you set for the framework to read, or keys in the internal runtime-annotation
///         registry.
///     </para>
///     <para>
///         <strong>Reserved Key Prefixes:</strong>
///         NPipeline reserves the following key prefixes, so avoid them for your own values:
///     </para>
///     <list type="table">
///         <listheader>
///             <term>Prefix</term>
///             <description>Purpose</description>
///         </listheader>
///         <item>
///             <term>
///                 <c>NPipeline.*</c>
///             </term>
///             <description>
///                 Extension hooks you place in <see cref="PipelineContext.Properties" /> for the framework to read,
///                 such as the sink decorators and lineage overrides below
///             </description>
///         </item>
///         <item>
///             <term>
///                 <c>testing.*</c>
///             </term>
///             <description>Test data and test-specific configuration in <see cref="PipelineContext.Items" /></description>
///         </item>
///         <item>
///             <term>
///                 <c>parallel.*</c>
///             </term>
///             <description>Parallel execution metrics, in the node runtime-annotation registry</description>
///         </item>
///         <item>
///             <term>
///                 <c>branch.metrics::</c>
///             </term>
///             <description>Branch execution metrics, in the node runtime-annotation registry</description>
///         </item>
///         <item>
///             <term>
///                 <c>diag.resilience.</c>
///             </term>
///             <description>Per-node resilience diagnostics, in the node runtime-annotation registry</description>
///         </item>
///     </list>
///     <para>
///         <strong>User-Defined Keys:</strong>
///         Users are free to add their own keys to context.Items, but should avoid using any of the reserved
///         prefixes listed above to prevent conflicts with NPipeline internal keys.
///     </para>
///     <example>
///         <code>
///         // Safe: Using strongly-typed PipelineContext properties
///         var context = PipelineContext.CreateDefault();
///         var retryOptions = context.ExecutionConfiguration.GlobalRetryOptions;
/// 
///         // Safe: User-defined key with clear naming
///         context.Items["MyApp.CustomSetting"] = "value";
/// 
///         // Unsafe: Using a reserved prefix - may conflict
///         context.Items["NPipeline.CustomFlag"] = true; // Avoid! Uses reserved prefix
///         </code>
///     </example>
/// </remarks>
public static class PipelineContextKeys
{
    /// <summary>Dead-letter sink decorator hook key (value: Func&lt;IDeadLetterSink?, IDeadLetterSink?&gt;).</summary>
    /// <remarks>
    ///     Allows extensions to decorate the resolved dead-letter sink at pipeline execution time, whether the pipeline or the
    ///     context supplied it. A sub-pipeline that inherits its parent's sink inherits it decorated, and the decorator is not
    ///     called again.
    /// </remarks>
    public const string DeadLetterSinkDecorator = "NPipeline.DeadLetterSinkDecorator";

    /// <summary>Lineage sink decorator hook key (value: Func&lt;ILineageSink?, ILineageSink?&gt;).</summary>
    /// <remarks>
    ///     Allows extensions to decorate the resolved lineage sink at pipeline execution time. A sub-pipeline that inherits
    ///     its parent's sink inherits it decorated, and the same decorator is not called again. A different decorator, set
    ///     on the sub-pipeline's own context, is applied on top.
    /// </remarks>
    public const string LineageSinkDecorator = "NPipeline.LineageSinkDecorator";

    /// <summary>
    ///     Resilience policy decorator hook key (value: <c>Func&lt;string?, IResiliencePolicy, IResiliencePolicy&gt;</c>).
    /// </summary>
    /// <remarks>
    ///     Allows extensions to decorate the resolved resilience policies at pipeline execution time, without replacing
    ///     them. It is called once per run for the run's policy, with a null node id, and once for each node that has its
    ///     own policy (<c>AddResiliencePolicy(handle, ...)</c>), with that node's id. A node without its own policy uses
    ///     the decorated run policy.
    /// </remarks>
    public const string ResiliencePolicyDecorator = "NPipeline.ResiliencePolicyDecorator";

    /// <summary>
    ///     Sub-pipeline context initializer hook key (value: <c>Action&lt;PipelineContext, PipelineContext&gt;</c>, called with
    ///     the parent context and then the new sub-pipeline context).
    /// </summary>
    /// <remarks>
    ///     Called by a node that runs a sub-pipeline, such as a composite node, after it creates the sub-pipeline's
    ///     context and before the sub-pipeline runs. It lets instrumentation carry its own state into sub-pipelines
    ///     whatever the node's context inheritance settings. Every sub-pipeline context gets the hook too, so it also
    ///     reaches nested sub-pipelines. A composite node runs one sub-pipeline per item, so keep it cheap.
    /// </remarks>
    public const string SubPipelineContextInitializer = "NPipeline.SubPipelineContextInitializer";

    /// <summary>
    ///     Pipeline sample recorder key (value: <c>IPipelineSampleRecorder</c>).
    /// </summary>
    public const string SampleRecorder = "NPipeline.SampleRecorder";

    /// <summary>
    ///     Runtime lineage options override key.
    ///     Supports either a <c>LineageOptions</c> value or a <c>Func&lt;LineageOptions?, LineageOptions?&gt;</c>
    ///     to derive options from the graph's configured baseline.
    /// </summary>
    public const string LineageOptionsOverride = "NPipeline.LineageOptionsOverride";

    /// <summary>
    ///     Runtime item-level lineage enablement override key (value: <c>bool</c>).
    ///     When present, this value overrides the graph's configured <c>ItemLevelLineageEnabled</c> flag for the run.
    /// </summary>
    public const string ItemLevelLineageEnabledOverride = "NPipeline.ItemLevelLineageEnabledOverride";

    /// <summary>Parent context for testing - format: "testing.parentContext" (value: PipelineContext)</summary>
    /// <remarks>Used by testing extensions to reference the parent pipeline context in nested scenarios.</remarks>
    public const string TestingParentContext = "testing.parentContext";

    // ===== PARALLEL EXECUTION METRICS =====
    /// <summary>Parallel execution metrics - format: "parallel.metrics::{nodeId}" (value: ParallelExecutionMetrics)</summary>
    /// <remarks>Stores comprehensive metrics about parallel execution for a specific node.</remarks>
    public static string ParallelMetrics(string nodeId) => $"parallel.metrics::{nodeId}";

    /// <summary>Parallel output capacity metrics - format: "parallel.metrics.output.capacity::{nodeId}" (value: int)</summary>
    /// <remarks>Tracks the output buffer capacity for parallel nodes.</remarks>
    public static string ParallelMetricsOutputCapacity(string nodeId) => $"parallel.metrics.output.capacity::{nodeId}";

    /// <summary>Parallel input high water mark - format: "parallel.metrics.input.highwater::{nodeId}" (value: int)</summary>
    /// <remarks>Tracks the peak input queue depth observed during parallel execution.</remarks>
    public static string ParallelMetricsInputHighWater(string nodeId) => $"parallel.metrics.input.highwater::{nodeId}";

    /// <summary>Parallel output high water mark - format: "parallel.metrics.output.highwater::{nodeId}" (value: int)</summary>
    /// <remarks>Tracks the peak output queue depth observed during parallel execution.</remarks>
    public static string ParallelMetricsOutputHighWater(string nodeId) => $"parallel.metrics.output.highwater::{nodeId}";

    /// <summary>Parallel retry events count - format: "parallel.metrics.retry.events::{nodeId}" (value: int)</summary>
    /// <remarks>Counts how many times retry was triggered during parallel execution.</remarks>
    public static string ParallelMetricsRetryEvents(string nodeId) => $"parallel.metrics.retry.events::{nodeId}";

    /// <summary>Items with retry - format: "parallel.metrics.retry.items::{nodeId}" (value: int)</summary>
    /// <remarks>Counts distinct items that required at least one retry.</remarks>
    public static string ParallelMetricsRetryItems(string nodeId) => $"parallel.metrics.retry.items::{nodeId}";

    /// <summary>Max item retry attempts - format: "parallel.metrics.retry.maxItemAttempts::{nodeId}" (value: int)</summary>
    /// <remarks>Tracks the maximum number of attempts for a single item during parallel execution.</remarks>
    public static string ParallelMetricsMaxItemRetryAttempts(string nodeId) => $"parallel.metrics.retry.maxItemAttempts::{nodeId}";

    /// <summary>Dropped newest items - format: "parallel.metrics.dropped.newest::{nodeId}" (value: int)</summary>
    /// <remarks>Count of items dropped when using drop-newest queue policy.</remarks>
    public static string ParallelMetricsDroppedNewest(string nodeId) => $"parallel.metrics.dropped.newest::{nodeId}";

    /// <summary>Dropped oldest items - format: "parallel.metrics.dropped.oldest::{nodeId}" (value: int)</summary>
    /// <remarks>Count of items dropped when using drop-oldest queue policy.</remarks>
    public static string ParallelMetricsDroppedOldest(string nodeId) => $"parallel.metrics.dropped.oldest::{nodeId}";

    /// <summary>Enqueued items - format: "parallel.metrics.enqueued::{nodeId}" (value: int)</summary>
    /// <remarks>Total count of items enqueued for processing in parallel execution.</remarks>
    public static string ParallelMetricsEnqueued(string nodeId) => $"parallel.metrics.enqueued::{nodeId}";

    /// <summary>Processed items - format: "parallel.metrics.processed::{nodeId}" (value: int)</summary>
    /// <remarks>Total count of items successfully processed in parallel execution.</remarks>
    public static string ParallelMetricsProcessed(string nodeId) => $"parallel.metrics.processed::{nodeId}";

    // ===== DIAGNOSTICS & RESILIENCE =====
    /// <summary>Diagnostics - resilience failures - format: "diag.resilience.{nodeId}.failures" (value: int)</summary>
    /// <remarks>The restarts a node made before its restart policy stopped restarting it.</remarks>
    public static string DiagnosticsResilienceFailures(string nodeId) => $"diag.resilience.{nodeId}.failures";

    /// <summary>Diagnostics - resilience throwing on failure - format: "diag.resilience.{nodeId}.throwingOnFailure" (value: bool)</summary>
    /// <remarks>Indicates whether the resilient strategy is throwing an exception due to repeated failures.</remarks>
    public static string DiagnosticsResilienceThrowingOnFailure(string nodeId) => $"diag.resilience.{nodeId}.throwingOnFailure";

    // ===== TESTING EXTENSIONS =====
    /// <summary>Source test data - format: "NPipeline.Testing.SourceData::{nodeId}" (value: List&lt;T&gt;)</summary>
    /// <remarks>Used by testing extensions to inject source data for InMemorySourceNode instances by node ID.</remarks>
    public static string TestingSourceData(string nodeId) => $"NPipeline.Testing.SourceData::{nodeId}";

    /// <summary>Source test data by type - format: "NPipeline.Testing.SourceData::{typeName}" (value: List&lt;T&gt;)</summary>
    /// <remarks>Used by testing extensions to inject source data for InMemorySourceNode instances by type name.</remarks>
    public static string TestingSourceDataByType(Type type)
    {
        ArgumentNullException.ThrowIfNull(type);
        return $"NPipeline.Testing.SourceData::{type.FullName}";
    }

    // ===== BRANCHING =====
    /// <summary>Branch execution metrics - format: "branch.metrics::{nodeId}" (value: BranchMetrics)</summary>
    /// <remarks>Stores branch-specific execution metrics for a node performing branching operations.</remarks>
    public static string BranchMetricsForNode(string nodeId) => $"branch.metrics::{nodeId}";
}
