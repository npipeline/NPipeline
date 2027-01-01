using System.Diagnostics;
using Microsoft.Extensions.Logging;
using NPipeline.Attributes;
using NPipeline.DataFlow.Branching;
using NPipeline.Execution;
using NPipeline.Execution.Annotations;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Observability.Configuration;
using NPipeline.Observability.Logging;
using NPipeline.Observability.Tracing;
using NPipeline.Pipeline;

namespace NPipeline.Observability;

/// <summary>
///     Default implementation of <see cref="IObservabilitySurface" /> centralizing logging, tracing and observer events.
/// </summary>
public sealed class ObservabilitySurface : IObservabilitySurface
{
    private readonly ObservabilityOptions? _defaultNodeOptions;

    /// <summary>
    ///     Initializes a new instance of the <see cref="ObservabilitySurface" /> class that records item counts only for nodes
    ///     configured with <c>WithObservability</c>.
    /// </summary>
    public ObservabilitySurface()
    {
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="ObservabilitySurface" /> class.
    /// </summary>
    /// <param name="defaultNodeOptions">
    ///     The options to observe a node with when it has none of its own, or null to observe only nodes configured with
    ///     <c>WithObservability</c>.
    /// </param>
    public ObservabilitySurface(ObservabilityOptions? defaultNodeOptions)
    {
        _defaultNodeOptions = defaultNodeOptions;
    }

    /// <summary>
    ///     Begins a pipeline run and returns the created activity.
    /// </summary>
    /// <typeparam name="TDefinition">The type of pipeline definition.</typeparam>
    /// <param name="context">The pipeline context.</param>
    /// <returns>The created pipeline activity.</returns>
    public IPipelineActivity BeginPipeline<TDefinition>(PipelineContext context) where TDefinition : IPipelineDefinition, new()
    {
        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        var activity = context.Observability.Tracer.StartActivity($"Pipeline.Run: {typeof(TDefinition).Name}");
        ObservabilitySurfaceLogMessages.PipelineStarting(logger, typeof(TDefinition).Name);
        WarnIfCollectorMissing(context, logger, typeof(TDefinition).Name);
        return activity;
    }

    /// <summary>
    ///     Records successful pipeline completion (branch metrics, final log) and disposes nothing (caller disposes activity scope).
    /// </summary>
    /// <typeparam name="TDefinition">The type of pipeline definition.</typeparam>
    /// <param name="context">The pipeline context.</param>
    /// <param name="graph">The pipeline graph.</param>
    /// <param name="pipelineActivity">The pipeline activity.</param>
    public async Task CompletePipeline<TDefinition>(PipelineContext context, PipelineGraph graph, IPipelineActivity pipelineActivity)
        where TDefinition : IPipelineDefinition, new()
    {
        // Emit branch metrics as tracing tags
        foreach (var kv in context.NodeEnvironment.NodeExecutionScopeRegistry.EnumerateRuntimeAnnotationsWithPrefix(ExecutionAnnotationKeys
                     .BranchMetricsPrefix))
        {
            if (kv.Value is BranchMetrics fm)
            {
                pipelineActivity.SetTag($"{kv.Key}.subscribers", fm.SubscriberCount);
                pipelineActivity.SetTag($"{kv.Key}.capacity", fm.PerSubscriberCapacity ?? -1);
                pipelineActivity.SetTag($"{kv.Key}.maxAggregateBacklog", fm.MaxAggregateBacklog);
                pipelineActivity.SetTag($"{kv.Key}.completed", fm.SubscribersCompleted);
                pipelineActivity.SetTag($"{kv.Key}.faulted", fm.Faulted);
            }
        }

        // Flush any remaining node scopes so dataflow completion timing is finalized before metrics are emitted.
        context.NodeEnvironment.NodeExecutionScopeRegistry.DisposeAllNodeScopes();

        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        ObservabilitySurfaceLogMessages.PipelineFinished(logger, typeof(TDefinition).Name);

        try
        {
            await EmitMetricsAsync<TDefinition>(context, true, null).ConfigureAwait(false);
        }
        catch (Exception emitEx)
        {
            ObservabilitySurfaceLogMessages.MetricsEmissionFailed(logger, emitEx, typeof(TDefinition).Name);
        }
    }

    /// <summary>
    ///     Records a pipeline failure (logs + activity exception).
    /// </summary>
    /// <typeparam name="TDefinition">The type of pipeline definition.</typeparam>
    /// <param name="context">The pipeline context.</param>
    /// <param name="ex">The exception that caused failure.</param>
    /// <param name="pipelineActivity">The pipeline activity.</param>
    public async Task FailPipeline<TDefinition>(PipelineContext context, Exception ex, IPipelineActivity pipelineActivity)
        where TDefinition : IPipelineDefinition, new()
    {
        context.NodeEnvironment.NodeExecutionScopeRegistry.DisposeAllNodeScopes();

        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        ObservabilitySurfaceLogMessages.PipelineFailed(logger, ex, typeof(TDefinition).Name);
        pipelineActivity.RecordException(ex);

        try
        {
            await EmitMetricsAsync<TDefinition>(context, false, ex).ConfigureAwait(false);
        }
        catch (Exception emitEx)
        {
            ObservabilitySurfaceLogMessages.MetricsEmissionFailedAfterPipelineFailure(logger, emitEx, typeof(TDefinition).Name);
        }
    }

    /// <summary>
    ///     Starts node execution, returning a scope with timing and activity.
    /// </summary>
    /// <param name="context">The pipeline context.</param>
    /// <param name="graph">The pipeline graph.</param>
    /// <param name="nodeDef">The node definition.</param>
    /// <param name="nodeInstance">The node instance.</param>
    /// <returns>A node observation scope containing timing and activity information.</returns>
    public NodeObservationScope BeginNode(PipelineContext context, PipelineGraph graph, NodeDefinition nodeDef, INode nodeInstance)
    {
        var tracer = context.Observability.Tracer;
        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        var nodeType = nodeInstance.GetType().Name;
        var activity = new NodeSpan(tracer.StartActivity($"Node.Execute: {nodeDef.Id}"));
        activity.SetTag("node.id", nodeDef.Id);
        activity.SetTag("node.type", nodeType);
        ObservabilitySurfaceLogMessages.NodeExecuting(logger, nodeDef.Id, nodeType);

        var observer = context.Observability.GuardedObserver;

        var startTs = DateTimeOffset.UtcNow;
        var startTimestamp = Stopwatch.GetTimestamp();
        observer.OnNodeStarted(new NodeExecutionStarted(nodeDef.Id, nodeType, startTs, context.RunIdentity.PipelineId, context.RunIdentity.PipelineName));

        // The node's kind lets the pipeline metrics count the items entering (sources) and leaving (sinks) the run.
        var collector = context.Observability.ObservabilityFactory.ResolveObservabilityCollector();
        collector?.RecordNodeKind(nodeDef.Id, nodeDef.Kind, context.RunIdentity.PipelineId, context.RunIdentity.PipelineName);

        // The node's own options (WithObservability) win; otherwise the surface's default, when AutoObserveAllNodes is on.
        IAutoObservabilityScope? autoObservabilityScope = null;
        var optionsKey = ObservabilityConfigurationExtensions.ObservabilityOptionsKey + ":" + nodeDef.Id;

        var nodeOptions = graph.ExecutionOptions.NodeExecutionAnnotations?.TryGetValue(optionsKey, out var optionsValue) == true &&
                          optionsValue is ObservabilityOptions obsOptions
            ? obsOptions
            : _defaultNodeOptions;

        if (collector != null && nodeOptions != null)
        {
            autoObservabilityScope = new AutoObservabilityScope(collector, nodeDef.Id, nodeOptions, context.RunIdentity.PipelineId,
                context.RunIdentity.PipelineName);
        }

        // Store the scope in context so execution strategies can access it to track item counts
        if (autoObservabilityScope != null)
        {
            ObservabilitySurfaceLogMessages.AutoObservabilityScopeStored(logger, nodeDef.Id);

            context.NodeEnvironment.NodeExecutionScopeRegistry.RegisterNodeObservabilityScope(
                nodeDef.Id,
                autoObservabilityScope,
                (scope, failureException) =>
                {
                    PublishNodeDataflowCompleted(
                        context,
                        nodeDef.Id,
                        nodeType,
                        startTs,
                        scope.GetTimingBreakdown(),
                        failureException);

                    // A streaming node's work happens after it "completes", so its span ends with its dataflow.
                    activity.End(failureException);
                });
        }

        return new NodeObservationScope(nodeDef.Id, nodeType, startTs, startTimestamp, activity, context.RunIdentity.PipelineId,
            context.RunIdentity.PipelineName,
            autoObservabilityScope);
    }

    /// <summary>
    ///     Records node success and returns NodeExecutionCompleted event for downstream persistence.
    /// </summary>
    /// <param name="context">The pipeline context.</param>
    /// <param name="scope">The node observation scope.</param>
    /// <returns>A NodeExecutionCompleted event with success information.</returns>
    public NodeExecutionCompleted CompleteNodeSuccess(PipelineContext context, NodeObservationScope scope)
    {
        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        ObservabilitySurfaceLogMessages.NodeFinished(logger, scope.NodeId);
        var duration = Stopwatch.GetElapsedTime(scope.StartTimestamp);

        // Check if AutoObservabilityScope recorded a failure
        var failureException = scope.AutoObservabilityScope?.GetFailureException();
        var success = failureException == null;

        var completed = new NodeExecutionCompleted(scope.NodeId, scope.NodeType, duration, success, failureException, scope.PipelineId,
            scope.PipelineName);

        context.Observability.GuardedObserver.OnNodeCompleted(completed);

        // Don't dispose AutoObservabilityScope here - it will be disposed when data pipe is fully consumed
        // For streaming execution, items are iterated after node "completes"

        // Without an observability scope nothing marks the end of the dataflow, so the span ends now.
        if (scope.AutoObservabilityScope is null)
            EndSpan(scope, null);

        return completed;
    }

    /// <summary>
    ///     Records node failure and returns NodeExecutionCompleted event for downstream persistence.
    /// </summary>
    /// <param name="context">The pipeline context.</param>
    /// <param name="scope">The node observation scope.</param>
    /// <param name="ex">The exception that caused the failure.</param>
    /// <returns>A NodeExecutionCompleted event with failure information.</returns>
    public NodeExecutionCompleted CompleteNodeFailure(PipelineContext context, NodeObservationScope scope, Exception ex)
    {
        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));

        if (context.NodeEnvironment.FailureOrigins.Find(ex) is { } failedNodeId && failedNodeId != scope.NodeId)
            ObservabilitySurfaceLogMessages.NodeStoppedByUpstreamFailure(logger, ex, scope.NodeId, failedNodeId);
        else
            ObservabilitySurfaceLogMessages.NodeFailed(logger, ex, scope.NodeId);

        var duration = Stopwatch.GetElapsedTime(scope.StartTimestamp);
        var completed = new NodeExecutionCompleted(scope.NodeId, scope.NodeType, duration, false, ex, scope.PipelineId, scope.PipelineName);

        context.Observability.GuardedObserver.OnNodeCompleted(completed);

        // Record failure on the registered node scope and dispose it.
        if (!context.NodeEnvironment.NodeExecutionScopeRegistry.RecordNodeFailureAndDispose(scope.NodeId, ex) &&
            scope.AutoObservabilityScope is IAutoObservabilityScope autoScope)
        {
            autoScope.RecordFailure(ex);
            autoScope.Dispose();
        }

        // Idempotent: the scope's completion callback may already have ended it.
        EndSpan(scope, ex);

        return completed;
    }

    /// <inheritdoc />
    public IPipelineActivity BeginPipeline(Type definitionType, PipelineContext context)
    {
        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        var activity = context.Observability.Tracer.StartActivity($"Pipeline.Run: {definitionType.Name}");
        ObservabilitySurfaceLogMessages.PipelineStarting(logger, definitionType.Name);
        WarnIfCollectorMissing(context, logger, definitionType.Name);
        return activity;
    }

    /// <inheritdoc />
    public async Task CompletePipeline(Type definitionType, PipelineContext context, PipelineGraph graph, IPipelineActivity pipelineActivity)
    {
        foreach (var kv in context.NodeEnvironment.NodeExecutionScopeRegistry.EnumerateRuntimeAnnotationsWithPrefix(ExecutionAnnotationKeys
                     .BranchMetricsPrefix))
        {
            if (kv.Value is BranchMetrics fm)
            {
                pipelineActivity.SetTag($"{kv.Key}.subscribers", fm.SubscriberCount);
                pipelineActivity.SetTag($"{kv.Key}.capacity", fm.PerSubscriberCapacity ?? -1);
                pipelineActivity.SetTag($"{kv.Key}.maxAggregateBacklog", fm.MaxAggregateBacklog);
                pipelineActivity.SetTag($"{kv.Key}.completed", fm.SubscribersCompleted);
                pipelineActivity.SetTag($"{kv.Key}.faulted", fm.Faulted);
            }
        }

        // Flush any remaining node scopes so dataflow completion timing is finalized before metrics are emitted.
        context.NodeEnvironment.NodeExecutionScopeRegistry.DisposeAllNodeScopes();

        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        ObservabilitySurfaceLogMessages.PipelineFinished(logger, definitionType.Name);

        try
        {
            await EmitMetricsAsync(definitionType, context, true, null).ConfigureAwait(false);
        }
        catch (Exception emitEx)
        {
            ObservabilitySurfaceLogMessages.MetricsEmissionFailed(logger, emitEx, definitionType.Name);
        }
    }

    /// <inheritdoc />
    public async Task FailPipeline(Type definitionType, PipelineContext context, Exception ex, IPipelineActivity pipelineActivity)
    {
        context.NodeEnvironment.NodeExecutionScopeRegistry.DisposeAllNodeScopes();

        var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ObservabilitySurface));
        ObservabilitySurfaceLogMessages.PipelineFailed(logger, ex, definitionType.Name);
        pipelineActivity.RecordException(ex);

        try
        {
            await EmitMetricsAsync(definitionType, context, false, ex).ConfigureAwait(false);
        }
        catch (Exception emitEx)
        {
            ObservabilitySurfaceLogMessages.MetricsEmissionFailedAfterPipelineFailure(logger, emitEx, definitionType.Name);
        }
    }

    /// <summary>
    ///     This surface is only registered by <c>AddNPipelineObservability</c>, so a context without a collector means the run
    ///     was started with a context that bypassed the container (typically <c>new PipelineContext()</c>), and nothing
    ///     will be recorded. A sub-pipeline is skipped: its parent run has already warned.
    /// </summary>
    private static void WarnIfCollectorMissing(PipelineContext context, ILogger logger, string pipelineName)
    {
        if (context.RunIdentity.IsNested ||
            context.Observability.ObservabilityFactory.ResolveObservabilityCollector() is not null)
            return;

        ObservabilitySurfaceLogMessages.ObservabilityCollectorMissing(logger, pipelineName);
    }

    private static void PublishNodeDataflowCompleted(
        PipelineContext context,
        string nodeId,
        string nodeType,
        DateTimeOffset startTime,
        NodeTimingBreakdown timingBreakdown,
        Exception? failureException)
    {
        var collector = context.Observability.ObservabilityFactory.ResolveObservabilityCollector();
        var metricsAlreadyCaptured = collector?.HasTimingBreakdown(nodeId, context.RunIdentity.PipelineId) == true;

        context.Observability.GuardedObserver.OnNodeDataflowCompleted(
            new NodeDataflowCompleted(
                nodeId,
                nodeType,
                startTime,
                DateTimeOffset.UtcNow,
                failureException is null,
                failureException,
                context.RunIdentity.PipelineId,
                context.RunIdentity.PipelineName,
                timingBreakdown,
                metricsAlreadyCaptured));
    }

    /// <summary>
    ///     Emits metrics to registered sinks if observability is enabled.
    /// </summary>
    /// <typeparam name="TDefinition">The type of pipeline definition.</typeparam>
    /// <param name="context">The pipeline context.</param>
    /// <param name="success">Whether pipeline execution was successful.</param>
    /// <param name="exception">Any exception that occurred during pipeline execution.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    private async Task EmitMetricsAsync<TDefinition>(PipelineContext context, bool success, Exception? exception) where TDefinition : IPipelineDefinition, new()
    {
        var collector = context.Observability.ObservabilityFactory.ResolveObservabilityCollector();

        if (collector is null)
            return;

        var startTime = context.RunIdentity.PipelineStartTimeUtc;

        var pipelineRunId = context.RunIdentity.RunId == Guid.Empty
            ? Guid.NewGuid()
            : context.RunIdentity.RunId;

        var endTime = DateTime.UtcNow;

        var pipelineName = string.IsNullOrWhiteSpace(context.RunIdentity.PipelineName)
            ? PipelineAttributeHelper.GetPipelineName(typeof(TDefinition))
            : context.RunIdentity.PipelineName!;

        try
        {
            await collector.EmitMetricsAsync(pipelineName, context.RunIdentity.PipelineId, pipelineRunId, startTime, endTime, success, exception,
                context.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            ReleaseIfSubPipeline(collector, context);
        }
    }

    private async Task EmitMetricsAsync(Type definitionType, PipelineContext context, bool success, Exception? exception)
    {
        var collector = context.Observability.ObservabilityFactory.ResolveObservabilityCollector();

        if (collector is null)
            return;

        var startTime = context.RunIdentity.PipelineStartTimeUtc;

        var pipelineRunId = context.RunIdentity.RunId == Guid.Empty
            ? Guid.NewGuid()
            : context.RunIdentity.RunId;

        var endTime = DateTime.UtcNow;

        try
        {
            await collector.EmitMetricsAsync(
                string.IsNullOrWhiteSpace(context.RunIdentity.PipelineName)
                    ? PipelineAttributeHelper.GetPipelineName(definitionType)
                    : context.RunIdentity.PipelineName!,
                context.RunIdentity.PipelineId,
                pipelineRunId,
                startTime,
                endTime,
                success,
                exception,
                context.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            ReleaseIfSubPipeline(collector, context);
        }
    }

    /// <summary>
    ///     Drops a sub-pipeline run's metrics once they are emitted, or could not be. A composite node starts one
    ///     sub-pipeline per item, so keeping them would grow the collector with every item. A top-level run's metrics stay
    ///     readable.
    /// </summary>
    private static void ReleaseIfSubPipeline(IObservabilityCollector collector, PipelineContext context)
    {
        if (context.RunIdentity.IsNested)
            collector.ReleasePipeline(context.RunIdentity.PipelineId);
    }

    private static void EndSpan(NodeObservationScope scope, Exception? exception)
    {
        if (scope.Activity is NodeSpan span)
            span.End(exception);
        else
        {
            if (exception is not null)
                scope.Activity.RecordException(exception);

            scope.Activity.Dispose();
        }
    }

    /// <summary>
    ///     The <c>Node.Execute</c> span, ended exactly once: by the node's completion, or by its dataflow's completion
    ///     when the node streams, whichever path applies.
    /// </summary>
    private sealed class NodeSpan(IPipelineActivity inner) : IPipelineActivity
    {
        private int _ended;

        public void SetTag(string key, object value) => inner.SetTag(key, value);

        public void RecordException(Exception exception) => inner.RecordException(exception);

        public void End(Exception? exception)
        {
            if (Interlocked.Exchange(ref _ended, 1) != 0)
                return;

            if (exception is not null)
                inner.RecordException(exception);

            inner.Dispose();
        }

        public void Dispose() => End(null);
    }
}
