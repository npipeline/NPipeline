using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.ErrorHandling;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Observability;
using NPipeline.Observability.Metrics;
using NPipeline.Reliability;

namespace NPipeline.Extensions.DependencyInjection;

/// <summary>
///     A dependency injection-based factory for creating instances of error handlers, lineage components, and observability components.
///     This implementation provides focused factories for different concerns while maintaining the same DI-based functionality.
/// </summary>
public sealed class DiHandlerFactory(IServiceProvider serviceProvider) : IErrorHandlerFactory, ILineageFactory, IObservabilityFactory
{
    private readonly ConcurrentDictionary<object, byte> _containerOwned = new(ReferenceEqualityComparer.Instance);

    /// <summary>
    ///     The container owns whatever it resolves; anything the factory constructs itself stays with the caller.
    /// </summary>
    public bool CallerOwnsCreatedInstance(object instance) => !_containerOwned.ContainsKey(instance);

    /// <summary>
    ///     Creates an instance of the specified dead-letter sink type.
    /// </summary>
    /// <param name="sinkType">The type of the dead-letter sink to create.</param>
    /// <returns>The registered sink, or a new one whose constructor arguments come from the container.</returns>
    /// <exception cref="InvalidOperationException">The container cannot supply one of the constructor's arguments.</exception>
    public IDeadLetterSink? CreateDeadLetterSink(Type sinkType)
    {
        var instance = serviceProvider.GetService(sinkType);

        if (instance is IDeadLetterSink dls)
        {
            MarkContainerOwned(dls);
            return dls;
        }

        return ActivatorUtilities.CreateInstance(serviceProvider, sinkType) as IDeadLetterSink;
    }

    /// <summary>
    ///     Creates an instance of the specified resilience policy type.
    /// </summary>
    /// <param name="policyType">The type of the resilience policy to create.</param>
    /// <returns>The registered policy, or a new one whose constructor arguments come from the container.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a resilience policy, or the container cannot supply one of the constructor's arguments.
    /// </exception>
    public IResiliencePolicy? CreateResiliencePolicy(Type policyType) => ResolveOrConstruct<IResiliencePolicy>(policyType);

    /// <summary>
    ///     Creates an instance of the specified lineage sink type.
    /// </summary>
    /// <param name="sinkType">The type of the lineage sink to create.</param>
    /// <returns>The registered sink, or a new one whose constructor arguments come from the container.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a lineage sink, or the container cannot supply one of the constructor's arguments.
    /// </exception>
    public ILineageSink? CreateLineageSink(Type sinkType) => ResolveOrConstruct<ILineageSink>(sinkType);

    /// <summary>
    ///     Creates an instance of the specified pipeline lineage sink type (explicit configuration path).
    /// </summary>
    /// <remarks>
    ///     Use this when a concrete sink type is explicitly configured via the builder or context. This is an imperative,
    ///     unambiguous request to construct that sink (typically via DI and falling back to ActivatorUtilities).
    /// </remarks>
    /// <param name="sinkType">The type of the pipeline lineage sink to create.</param>
    /// <returns>The registered sink, or a new one whose constructor arguments come from the container.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a pipeline lineage sink, or the container cannot supply one of the constructor's arguments.
    /// </exception>
    public IPipelineLineageSink? CreatePipelineLineageSink(Type sinkType) => ResolveOrConstruct<IPipelineLineageSink>(sinkType);

    /// <summary>
    ///     Resolves an optional provider capable of supplying a default pipeline lineage sink (implicit default path).
    /// </summary>
    /// <remarks>
    ///     This is consulted only when no explicit sink (instance or type) is configured and item-level lineage is enabled.
    ///     It allows optional packages (e.g., NPipeline.Lineage) to supply a sensible default without reflection.
    ///     Returns null when no provider is registered or available.
    /// </remarks>
    /// <returns>An <see cref="IPipelineLineageSinkProvider" /> instance or null.</returns>
    public IPipelineLineageSinkProvider? ResolvePipelineLineageSinkProvider() => serviceProvider.GetService<IPipelineLineageSinkProvider>();

    /// <summary>
    ///     Resolves an optional lineage collector for tracking data lineage.
    /// </summary>
    /// <returns>An <see cref="ILineageCollector" /> instance or null if lineage is not enabled.</returns>
    public ILineageCollector? ResolveLineageCollector() => serviceProvider.GetService<ILineageCollector>();

    /// <summary>
    ///     Creates a lineage report for the given pipeline.
    /// </summary>
    public PipelineLineageReport? CreateLineageReport(string pipelineName, Guid pipelineId, PipelineGraph graph, Guid runId) => null;

    /// <summary>
    ///     Resolves an optional observability collector for tracking performance metrics.
    /// </summary>
    /// <returns>An <see cref="IObservabilityCollector" /> instance or null if observability is not enabled.</returns>
    public IObservabilityCollector? ResolveObservabilityCollector() => serviceProvider.GetService<IObservabilityCollector>();

    /// <summary>
    ///     Resolves an optional metrics sink for recording node-level metrics.
    /// </summary>
    /// <returns>An <see cref="IMetricsSink" /> instance or null if no sink is registered.</returns>
    public IMetricsSink? ResolveMetricsSink() => serviceProvider.GetService<IMetricsSink>();

    /// <summary>
    ///     Resolves an optional pipeline metrics sink for recording pipeline-level metrics.
    /// </summary>
    /// <returns>An <see cref="IPipelineMetricsSink" /> instance or null if no sink is registered.</returns>
    public IPipelineMetricsSink? ResolvePipelineMetricsSink() => serviceProvider.GetService<IPipelineMetricsSink>();

    private T ResolveOrConstruct<T>(Type type) where T : class
    {
        ArgumentNullException.ThrowIfNull(type);

        if (!typeof(T).IsAssignableFrom(type))
            throw new InvalidOperationException($"Type '{type.FullName}' does not implement {typeof(T).Name}.");

        if (serviceProvider.GetService(type) is T resolved)
        {
            MarkContainerOwned(resolved);
            return resolved;
        }

        return (T)ActivatorUtilities.CreateInstance(serviceProvider, type);
    }

    /// <summary>
    ///     Remembers an instance the container owns. Only disposable instances matter to the ownership check, so the
    ///     others are not held for the factory's lifetime.
    /// </summary>
    private void MarkContainerOwned(object instance)
    {
        if (instance is IDisposable or IAsyncDisposable)
            _ = _containerOwned.TryAdd(instance, 0);
    }
}
