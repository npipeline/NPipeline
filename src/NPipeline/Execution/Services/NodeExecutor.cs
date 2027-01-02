using System.Diagnostics;
using NPipeline.Attributes.Lineage;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Routing;
using NPipeline.Execution.Annotations;
using NPipeline.Execution.Lineage;
using NPipeline.Execution.Plans;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Services;

/// <summary>
///     Service responsible for executing a single node within a pipeline graph.
/// </summary>
public sealed class NodeExecutor(
    ILineage lineage,
    IPipeMergeService pipeMergeService,
    DataStreamWrapperService dataStreamWrapperService)
    : INodeExecutor
{
    /// <summary>
    ///     Plan-based execution path: the only execution path for node execution.
    /// </summary>
    public Task ExecuteAsync(
        NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        IReadOnlyDictionary<string, NodeDefinition> nodeDefinitionMap)
    {
        var nodeDef = nodeDefinitionMap[plan.NodeId];
        var instance = nodeInstances[plan.NodeId];

        return plan.Kind switch
        {
            NodeKind.Source or NodeKind.CompositeInput when plan.ExecuteSource is not null =>
                ExecuteSourcePlanAsync(plan, graph, context, nodeOutputs, nodeInstances, instance),

            NodeKind.Transform or NodeKind.StreamTransform or NodeKind.Tap or NodeKind.Branch or NodeKind.Route
                or NodeKind.Lookup or NodeKind.Composite or NodeKind.Batch when plan.ExecuteTransform is not null =>
                ExecuteTransformPlanAsync(plan, graph, context, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, nodeDef, instance),

            NodeKind.Join when plan.ExecuteJoin is not null =>
                ExecuteJoinPlanAsync(plan, graph, context, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, nodeDef, instance),

            NodeKind.Aggregate when plan.ExecuteAggregate is not null =>
                ExecuteAggregatePlanAsync(plan, graph, context, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, nodeDef, instance),

            NodeKind.Sink or NodeKind.CompositeOutput when plan.ExecuteSink is not null =>
                ExecuteSinkPlanAsync(plan, graph, context, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, nodeDef, instance),

            _ => throw new NotSupportedException(ErrorMessages.NodeKindNotSupported(plan.Kind.ToString())),
        };
    }

    private async Task ExecuteSourcePlanAsync(NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        INode instance)
    {
        IDataStream output;

        // OpenStream runs synchronously inside this scope, so a source can capture its id (SourceNode.OpenDeadLetterChannel).
        using (NodeScope.Enter(plan.NodeId))
        {
            output = await plan.ExecuteSource!(instance, context, context.CancellationToken).ConfigureAwait(false);
        }

        // Counted on a handle the output releases once it is read to the end, so the source's observation ends with
        // its dataflow. Wrapped before lineage and fan-out, so each item the source yields is counted once.
        output = NodeItemCounting.Wrap(output, context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(plan.NodeId),
            NodeItemCount.Emitted, ownsScope: true);

        if (graph.Lineage.ItemLevelLineageEnabled)
            output = lineage.WrapSourceStream(output, plan.NodeId, context.RunIdentity.PipelineId, context.RunIdentity.PipelineName,
                graph.Lineage.LineageOptions);

        var counter = context.Observability.ProcessedItemsCounter;
        output = dataStreamWrapperService.WrapWithCountingAndBranching(output, counter, context, graph, plan.NodeId, nodeInstances);
        context.RegisterForDisposal(output);
        nodeOutputs[plan.NodeId] = output;
    }

    private async Task ExecuteTransformPlanAsync(NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        IReadOnlyDictionary<string, NodeDefinition> nodeDefinitionMap,
        NodeDefinition nodeDef,
        INode instance)
    {
        // Transform outputs are lazily drained by the terminal below the fan-out, so the input edge views must not
        // be released here; passing null means GetNodeInputAsync does not resolve edge-routed views to disposable
        // views, and instead leaves the raw multicast edge view (still alive) as the input.
        var input = await GetNodeInputAsync(plan.NodeId, graph, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, context.CancellationToken)
            .ConfigureAwait(false);

        var strategy = NodeExecutionStrategyResolver.Resolve(nodeDef, instance);
        IDataStream transformed;

        if (graph.Lineage.ItemLevelLineageEnabled)
        {
            var adapter = nodeDef.LineageAdapter ?? throw new InvalidOperationException(ErrorMessages.LineageAdapterMissing(plan.NodeId));

            // Started here, not by the adapter, because only the executor knows the strategy the node runs under. A
            // declared mapper wins in the adapter, so the strategy's provenance reports are not used in that case, and
            // claiming them would leave the strategy's Inputs and Outcomes without the Forget that releases them.
            context.Lineage.Outcomes.BeginNode(plan.NodeId,
                LineageProvenanceSupport.Reports(strategy, instance) && nodeDef.LineageMapperType is null, context.Lineage.LineageSink);

            var (unwrapped, rewrap) = adapter(input, plan.NodeId, context, nodeDef.DeclaredCardinality ?? TransformCardinality.OneToOne,
                graph.Lineage.LineageOptions);

            var transformTask = plan.ExecuteTransform!(instance, strategy, unwrapped, context, context.CancellationToken);

            var raw = transformTask.IsCompletedSuccessfully
                ? transformTask.Result
                : await transformTask.ConfigureAwait(false);

            transformed = rewrap(raw);
        }
        else
        {
            var transformTask = plan.ExecuteTransform!(instance, strategy, input, context, context.CancellationToken);

            transformed = transformTask.IsCompletedSuccessfully
                ? transformTask.Result
                : await transformTask.ConfigureAwait(false);
        }

        var counter = context.Observability.ProcessedItemsCounter;
        transformed = dataStreamWrapperService.WrapWithCountingAndBranching(transformed, counter, context, graph, plan.NodeId, nodeInstances);
        var disposable = transformed as IAsyncDisposable;
        context.RegisterForDisposal(disposable);

        nodeOutputs[plan.NodeId] = transformed;
    }

    private async Task ExecuteJoinPlanAsync(NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        IReadOnlyDictionary<string, NodeDefinition> nodeDefinitionMap,
        NodeDefinition nodeDef,
        INode instance)
    {
        // One handle for the whole node: the merge can finish reading the inputs before the output is read, so the
        // inputs count on the handle the output holds rather than releasing their own and ending the observation early.
        var observabilityScope = context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(plan.NodeId);

        // Gather inputs and merge using existing merge service (still reflection-free path).
        var joinInputPipes = new List<IDataStream>();

        foreach (var edge in inputLookup[plan.NodeId])
        {
            var edgeInput = TrackInputFlow(context, plan.NodeId, ResolveEdgeInput(edge, nodeOutputs, plan.NodeId));
            joinInputPipes.Add(NodeItemCounting.Wrap(edgeInput, observabilityScope, NodeItemCount.Processed, ownsScope: false));
        }

        var merged = await pipeMergeService
            .MergeAsync(nodeDef, instance, joinInputPipes, ExecutionAnnotationsService.GetMergeCapacity(graph, plan.NodeId), context.CancellationToken)
            .ConfigureAwait(false);
        IDataStream output;

        if (graph.Lineage.ItemLevelLineageEnabled)
        {
            var (unwrappedInput, inputLineageContext) = lineage.PrepareInputWithLineageContext(merged, context.CancellationToken);
            context.RegisterForDisposal(unwrappedInput as IAsyncDisposable ?? merged);

            unwrappedInput = NodeTimingDataStreamWrapper.WrapInputWait(unwrappedInput, observabilityScope);

            var rawOutput = await plan.ExecuteJoin!(instance, [unwrappedInput], context, context.CancellationToken).ConfigureAwait(false);
            var expectedOut = nodeDef.OutputType ?? rawOutput.GetDataType();

            if (rawOutput.GetDataType() != expectedOut)
                rawOutput = AdaptOutput(plan, rawOutput, expectedOut, $"JoinResult_{plan.NodeId}");

            output = lineage.WrapNodeOutputFromInputLineage(
                rawOutput,
                inputLineageContext,
                plan.NodeId,
                context.RunIdentity.PipelineId,
                context.RunIdentity.PipelineName,
                graph.Lineage.LineageOptions,
                LineageOutcomeReason.Joined,
                nodeDef.LineageMapperType,
                context.CancellationToken);
        }
        else
        {
            merged = NodeTimingDataStreamWrapper.WrapInputWait(merged, observabilityScope);
            output = await plan.ExecuteJoin!(instance, [merged], context, context.CancellationToken).ConfigureAwait(false);

            // Ensure typed output if delegate returned an untyped/object pipe
            if (nodeDef.OutputType is not null && output.GetDataType() != nodeDef.OutputType)
            {
                output = AdaptOutput(plan, output, nodeDef.OutputType, $"JoinResult_{plan.NodeId}");

                if (output.GetDataType() != nodeDef.OutputType)
                {
                    throw new InvalidOperationException(
                        ErrorMessages.NodeOutputTypeMismatch(plan.NodeId, "Join", nodeDef.OutputType, output.GetDataType()));
                }
            }
        }

        output = NodeItemCounting.Wrap(output, observabilityScope, NodeItemCount.Emitted, ownsScope: true);

        var counter = context.Observability.ProcessedItemsCounter;
        output = dataStreamWrapperService.WrapWithCountingAndBranching(output, counter, context, graph, plan.NodeId, nodeInstances);
        var disposable = output as IAsyncDisposable;
        context.RegisterForDisposal(disposable);

        nodeOutputs[plan.NodeId] = output;
    }

    private async Task ExecuteAggregatePlanAsync(NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        IReadOnlyDictionary<string, NodeDefinition> nodeDefinitionMap,
        NodeDefinition nodeDef,
        INode instance)
    {
        // As for joins, one handle spans the input and the output, and the output releases it.
        var observabilityScope = context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(plan.NodeId);

        var input = TrackInputFlow(context, plan.NodeId,
            await GetNodeInputAsync(plan.NodeId, graph, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, context.CancellationToken)
                .ConfigureAwait(false));

        input = NodeItemCounting.Wrap(input, observabilityScope, NodeItemCount.Processed, ownsScope: false);

        IDataStream output;

        if (graph.Lineage.ItemLevelLineageEnabled)
        {
            var (unwrappedInput, inputLineageContext) = lineage.PrepareInputWithLineageContext(input, context.CancellationToken);
            context.RegisterForDisposal(unwrappedInput as IAsyncDisposable ?? input);

            unwrappedInput = NodeTimingDataStreamWrapper.WrapInputWait(unwrappedInput, observabilityScope);
            output = await plan.ExecuteAggregate!(instance, unwrappedInput, context, context.CancellationToken).ConfigureAwait(false);

            // Adapt aggregate output to declared OutputType prior to lineage wrapping so sinks get strongly typed pipes.
            if (nodeDef.OutputType is not null && output.GetDataType() != nodeDef.OutputType)
                output = AdaptOutput(plan, output, nodeDef.OutputType, $"AggregateResult_{plan.NodeId}");

            output = lineage.WrapNodeOutputFromInputLineage(
                output,
                inputLineageContext,
                plan.NodeId,
                context.RunIdentity.PipelineId,
                context.RunIdentity.PipelineName,
                graph.Lineage.LineageOptions,
                LineageOutcomeReason.Aggregated,
                nodeDef.LineageMapperType,
                context.CancellationToken);
        }
        else
        {
            input = NodeTimingDataStreamWrapper.WrapInputWait(input, observabilityScope);
            output = await plan.ExecuteAggregate!(instance, input, context, context.CancellationToken).ConfigureAwait(false);

            // Ensure output pipe matches declared result type for downstream strict casting (e.g., SinkNode<T>).
            if (nodeDef.OutputType is not null && output.GetDataType() != nodeDef.OutputType)
            {
                output = AdaptOutput(plan, output, nodeDef.OutputType, $"AggregateResult_{plan.NodeId}");

                if (output.GetDataType() != nodeDef.OutputType)
                {
                    throw new InvalidOperationException(
                        ErrorMessages.NodeOutputTypeMismatch(plan.NodeId, "Aggregate", nodeDef.OutputType, output.GetDataType()));
                }
            }
        }

        output = NodeItemCounting.Wrap(output, observabilityScope, NodeItemCount.Emitted, ownsScope: true);

        var counter = context.Observability.ProcessedItemsCounter;
        output = dataStreamWrapperService.WrapWithCountingAndBranching(output, counter, context, graph, plan.NodeId, nodeInstances);
        context.RegisterForDisposal(output as IAsyncDisposable ?? input);
        nodeOutputs[plan.NodeId] = output;
    }

    private async Task ExecuteSinkPlanAsync(NodeExecutionPlan plan,
        PipelineGraph graph,
        PipelineContext context,
        ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances,
        IReadOnlyDictionary<string, NodeDefinition> nodeDefinitionMap,
        NodeDefinition nodeDef,
        INode instance)
    {
        var input = TrackInputFlow(context, plan.NodeId,
            await GetNodeInputAsync(plan.NodeId, graph, inputLookup, nodeOutputs, nodeInstances, nodeDefinitionMap, context.CancellationToken)
                .ConfigureAwait(false));

        var effectiveInput = input;

        if (graph.Lineage.ItemLevelLineageEnabled)
        {
            var lineageUnwrap = nodeDef.SinkLineageUnwrap ??
                                throw new InvalidOperationException(ErrorMessages.SinkNodeLineageUnwrapMissing(plan.NodeId));

            effectiveInput = lineageUnwrap(input, context.Lineage.LineageSink, plan.NodeId, context.RunIdentity.PipelineId, context.RunIdentity.PipelineName,
                graph.Lineage.LineageOptions, context.CancellationToken);
        }

        // The attempt's handle is released even when the attempt fails: the execution stage holds a retry-spanning
        // handle for sinks, so the registration - and the scope the next attempt records to - survives this attempt.
        // A terminal failure is disposed by CompleteNodeFailure.
        var observabilityScope = context.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope(plan.NodeId);
        effectiveInput = NodeTimingDataStreamWrapper.WrapInputWait(effectiveInput, observabilityScope);

        // Node retry runs a sink again only if it has read nothing, so counting each item read never double-counts.
        effectiveInput = NodeItemCounting.Wrap(effectiveInput, observabilityScope, NodeItemCount.Processed, ownsScope: false);

        var before = observabilityScope.GetTimingBreakdown();
        var sinkStart = Stopwatch.GetTimestamp();

        try
        {
            // The scope flows into ConsumeAsync, so a sink can capture its id (SinkNode.OpenDeadLetterChannel).
            using (NodeScope.Enter(plan.NodeId))
            {
                await plan.ExecuteSink!(instance, effectiveInput, context, context.CancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            var sinkElapsed = Stopwatch.GetElapsedTime(sinkStart);

            var after = observabilityScope.GetTimingBreakdown();
            var inputWaitDelta = after.InputWaitDuration - before.InputWaitDuration;
            var outputBlockDelta = after.OutputBlockDuration - before.OutputBlockDuration;
            var exclusiveWork = sinkElapsed - inputWaitDelta - outputBlockDelta;

            if (exclusiveWork > TimeSpan.Zero)
                observabilityScope.AddWork(exclusiveWork);

            observabilityScope.Dispose();
        }

        nodeOutputs[plan.NodeId] = null; // sinks produce no downstream pipe
    }

    /// <summary>
    ///     Wraps a node's input so that node retry can tell whether the node consumed any, when node retry asked.
    /// </summary>
    /// <remarks>
    ///     Only nodes that drain their input while executing need this: sinks, aggregates, and joins. A transform
    ///     returns its output stream without reading its input, so its execution never consumes input.
    /// </remarks>
    private static IDataStream TrackInputFlow(PipelineContext context, string nodeId, IDataStream input) =>
        context.ExecutionConfiguration.GetInputFlow(nodeId) is { } flow
            ? InputFlowTracking.Wrap(input, flow)
            : input;

    private async Task<IDataStream> GetNodeInputAsync(string nodeId, PipelineGraph graph, ILookup<string, Edge> inputLookup,
        IDictionary<string, IDataStream?> nodeOutputs,
        IReadOnlyDictionary<string, INode> nodeInstances, IReadOnlyDictionary<string, NodeDefinition> nodeDefinitions,
        CancellationToken cancellationToken)
    {
        var inputEdges = inputLookup[nodeId].ToList();

        if (inputEdges.Count == 0)
            throw new InvalidOperationException(ErrorMessages.NodeMissingInputConnection(nodeId, "unknown", "unknown"));

        var inputPipes = new List<IDataStream>(inputEdges.Count);
        foreach (var edge in inputEdges)
            inputPipes.Add(ResolveEdgeInput(edge, nodeOutputs, nodeId));

        var nodeDef = nodeDefinitions[nodeId];

        if (nodeDef.Kind != NodeKind.Join)
            ValidateRuntimeInputContract(graph, nodeId, inputPipes);

        if (inputPipes.Count == 1)
            return inputPipes[0];

        var targetNode = nodeInstances[nodeId];
        return await pipeMergeService
            .MergeAsync(nodeDef, targetNode, inputPipes, ExecutionAnnotationsService.GetMergeCapacity(graph, nodeId), cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    ///     Resolves the input a specific incoming edge delivers, handing a fan-out node's output the branch this
    ///     edge represents instead of the next unclaimed subscriber channel.
    /// </summary>
    /// <param name="edge">The incoming edge whose upstream output is resolved.</param>
    /// <param name="nodeOutputs">The outputs produced by nodes executed so far.</param>
    /// <param name="nodeId">The id of the node this edge feeds, used only for error messages.</param>
    /// <remarks>
    ///     The view is never released here: the consuming node's output may be lazy, and node retry reads the same
    ///     channel again. The execution stage releases routed edges once every terminal below the node has finished.
    /// </remarks>
    private static IDataStream ResolveEdgeInput(Edge edge, IDictionary<string, IDataStream?> nodeOutputs, string nodeId)
    {
        if (!nodeOutputs.TryGetValue(edge.SourceNodeId, out var upstream) || upstream is null)
            throw new InvalidOperationException(ErrorMessages.OutputNotFoundForSourceNode(edge.SourceNodeId) + $" when processing node '{nodeId}'.");

        if (upstream is not IEdgeRoutedDataStream routed)
            return upstream;

        return routed.GetEdgeView(edge);
    }

    private static void ValidateRuntimeInputContract(PipelineGraph graph, string nodeId, IReadOnlyList<IDataStream> inputPipes)
    {
        if (graph.ExecutionOptions.NodeExecutionAnnotations?.TryGetValue(
                ExecutionAnnotationKeys.RuntimeStreamContractForNode(nodeId),
                out var contractObj) != true ||
            contractObj is not RuntimeNodeStreamContract { EffectiveInputItemType: { } expectedType })
            return;

        foreach (var pipe in inputPipes)
        {
            var actualType = pipe.GetDataType();

            // Allow interface/base-type compatibility (e.g., IReadOnlyCollection<T> for IEnumerable<T> inputs).
            if (!expectedType.IsAssignableFrom(actualType))
                throw new InvalidOperationException(ErrorMessages.InputStreamContractMismatch(nodeId, expectedType, actualType));
        }
    }

    private static IDataStream AdaptOutput(NodeExecutionPlan plan, IDataStream output, Type expectedType, string streamName)
    {
        if (plan.AdaptOutput is null)
        {
            throw new InvalidOperationException(
                ErrorMessages.OutputAdaptationUnavailable(plan.NodeId, expectedType, output.GetDataType()));
        }

        return plan.AdaptOutput(output, streamName);
    }
}
