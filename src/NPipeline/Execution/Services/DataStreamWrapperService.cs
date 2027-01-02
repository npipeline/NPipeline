using System.Collections.Concurrent;
using Microsoft.Extensions.Logging;
using NPipeline.DataFlow;
using NPipeline.DataFlow.Branching;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Routing;
using NPipeline.ErrorHandling;
using NPipeline.Execution.Annotations;
using NPipeline.Execution.Caching;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Observability.Logging;
using NPipeline.Pipeline;

namespace NPipeline.Execution.Services;

/// <summary>
///     Provides wrapping that combines counting and multicasting in a single operation.
///     This eliminates one layer of DataStream wrapping compared to wrapping counting and multicasting separately.
/// </summary>
/// <remarks>
///     Every node's output passes through here, so the wrapper is also where a failure is recorded as having come from the
///     node. See <see cref="FailureOrigins" />.
/// </remarks>
public sealed class DataStreamWrapperService
{
    // Cache of per-T multicast wrappers (single reflection on miss, zero reflection on hot path).
    private static readonly ConcurrentDictionary<Type, IOptimizedWrapper> WrapperCache = new();

    /// <summary>
    ///     Wraps a data pipe with counting and optional multicasting in a single optimized layer.
    /// </summary>
    /// <param name="pipe">The source data pipe to wrap.</param>
    /// <param name="counter">The stats counter for item counting.</param>
    /// <param name="context">The pipeline context.</param>
    /// <param name="graph">The pipeline graph.</param>
    /// <param name="nodeId">The ID of the current node.</param>
    /// <param name="nodeInstances">The run's node instances, which decide whether the node's edges can be bounded.</param>
    /// <returns>An optimized data pipe with counting and optional multicasting.</returns>
    public IDataStream WrapWithCountingAndBranching(
        IDataStream pipe,
        StatsCounter counter,
        PipelineContext context,
        PipelineGraph graph,
        string nodeId,
        IReadOnlyDictionary<string, INode> nodeInstances)
    {
        // Precomputed once per graph shape; this used to scan the whole edge array per node.
        var outgoingEdges = GraphTopology.For(graph).OutgoingFrom(nodeId);
        var branchCount = outgoingEdges.Length;
        var routeOptions = GetRouteOptions(graph, nodeId);
        var isRouteNode = graph.NodeDefinitionMap.TryGetValue(nodeId, out var nodeDef) && nodeDef.Kind == NodeKind.Route;
        var useConditionalRouting = isRouteNode && routeOptions is not null;
        var dataType = pipe.GetDataType();

        var wrapper = CollectibleAwareCache.GetOrAdd(WrapperCache, dataType, dataType.IsCollectible, static t => IOptimizedWrapper.Create(t));
        var origins = context.NodeEnvironment.FailureOrigins;
        Action<Exception> onFailure = ex => origins.Record(ex, nodeId);

        if (!useConditionalRouting && branchCount <= 1)
        {
            // No branching needed - use simple counting passthrough
            return wrapper.WrapPassthrough(pipe, counter, onFailure);
        }

        // Branching or conditional routing needed - use combined counting + multicast wrappers
        var capacity = FanOutBuffering.ResolveCapacity(graph, nodeId, nodeInstances, out var outOfStepReader);
        var metrics = new BranchMetrics();
        context.NodeEnvironment.NodeExecutionScopeRegistry.SetRuntimeAnnotation(ExecutionAnnotationKeys.BranchMetricsForNode(nodeId), metrics);

        var logger = context.Observability.LoggerFactory.CreateLogger("CountingMulticastDataStream");

        if (outOfStepReader is not null)
        {
            // A sub-pipeline runs once per item, so a warning from each of its runs would bury everything else.
            var level = context.RunIdentity.IsNested
                ? LogLevel.Debug
                : LogLevel.Warning;

            DataStreamLog.FanOutLeftUnbounded(logger, level, nodeId, outOfStepReader);
        }

        if (useConditionalRouting)
            return wrapper.WrapConditionalMulticast(pipe, counter, outgoingEdges, capacity, routeOptions!, metrics, logger, onFailure);

        return wrapper.WrapMulticast(pipe, counter, branchCount, capacity, metrics, outgoingEdges, logger, onFailure);
    }

    private static object? GetRouteOptions(PipelineGraph graph, string nodeId) =>
        graph.ExecutionOptions.NodeExecutionAnnotations?.TryGetValue(ExecutionAnnotationKeys.RouteOptionsForNode(nodeId), out var routeOptions) == true
            ? routeOptions
            : null;

    // Internal wrapper abstraction avoids per-call reflection.
    private interface IOptimizedWrapper
    {
        IDataStream WrapPassthrough(IDataStream pipe, StatsCounter counter, Action<Exception> onFailure);

        IDataStream WrapMulticast(
            IDataStream pipe,
            StatsCounter counter,
            int subscribers,
            int? perSubscriberBuffer,
            BranchMetrics metrics,
            IReadOnlyList<Edge> outgoingEdges,
            ILogger logger,
            Action<Exception> onFailure);

        IDataStream WrapConditionalMulticast(
            IDataStream pipe,
            StatsCounter counter,
            IReadOnlyList<Edge> outgoingEdges,
            int? perSubscriberBuffer,
            object routeOptions,
            BranchMetrics metrics,
            ILogger logger,
            Action<Exception> onFailure);

        static IOptimizedWrapper Create(Type t)
        {
            var wrapperType = typeof(OptimizedWrapper<>).MakeGenericType(t);
            return (IOptimizedWrapper)Activator.CreateInstance(wrapperType)!;
        }
    }

    private sealed class OptimizedWrapper<T> : IOptimizedWrapper
    {
        public IDataStream WrapPassthrough(IDataStream pipe, StatsCounter counter, Action<Exception> onFailure)
        {
            var typed = (IDataStream<T>)pipe;
            return new CountingPassthroughDataStream<T>(typed, counter, onFailure);
        }

        public IDataStream WrapMulticast(
            IDataStream pipe,
            StatsCounter counter,
            int subscribers,
            int? perSubscriberBuffer,
            BranchMetrics metrics,
            IReadOnlyList<Edge> outgoingEdges,
            ILogger logger,
            Action<Exception> onFailure)
        {
            var typed = (IDataStream<T>)pipe;
            return new CountingMulticastDataStream<T>(typed, counter, subscribers, perSubscriberBuffer, metrics, outgoingEdges, logger,
                onFailure);
        }

        public IDataStream WrapConditionalMulticast(
            IDataStream pipe,
            StatsCounter counter,
            IReadOnlyList<Edge> outgoingEdges,
            int? perSubscriberBuffer,
            object routeOptions,
            BranchMetrics metrics,
            ILogger logger,
            Action<Exception> onFailure)
        {
            var typed = (IDataStream<T>)pipe;

            var typedRouteOptions = routeOptions as RouteOptions<T>;

            if (typedRouteOptions is null)
            {
                throw new InvalidOperationException(
                    $"Route options type mismatch for routed stream '{typed.StreamName}'. " +
                    $"Expected {TypeNameFormatter.GetAssemblyQualifiedName(typeof(RouteOptions<T>))} but got {TypeNameFormatter.GetAssemblyQualifiedName(routeOptions.GetType())}. " +
                    "Route options must be normalized to runtime stream item type by RuntimePipelineBinder.");
            }

            return new CountingConditionalMulticastDataStream<T>(
                typed,
                counter,
                outgoingEdges,
                perSubscriberBuffer,
                typedRouteOptions,
                metrics,
                logger,
                onFailure);
        }
    }
}
