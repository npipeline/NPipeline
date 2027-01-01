using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Graph;

namespace NPipeline.Lineage;

/// <summary>
///     Factory for resolving lineage-related components from a dependency injection container.
/// </summary>
public sealed class DiLineageFactory : ILineageFactory
{
    private readonly IServiceProvider _serviceProvider;
    private readonly ConcurrentDictionary<object, byte> _containerOwned = new(ReferenceEqualityComparer.Instance);

    /// <summary>
    ///     Initializes a new instance of the <see cref="DiLineageFactory" /> class.
    /// </summary>
    /// <param name="serviceProvider">The service provider to resolve components from.</param>
    public DiLineageFactory(IServiceProvider serviceProvider)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    }

    /// <summary>
    ///     The container owns whatever it resolves; anything the factory constructs itself stays with the caller.
    /// </summary>
    public bool CallerOwnsCreatedInstance(object instance) => !_containerOwned.ContainsKey(instance);

    /// <summary>
    ///     Creates an instance of the specified lineage sink type.
    /// </summary>
    /// <param name="sinkType">The type of the lineage sink to create.</param>
    /// <returns>The registered sink, or a new one whose constructor arguments come from the container.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a lineage sink, or the container cannot supply one of the constructor's arguments.
    /// </exception>
    public ILineageSink? CreateLineageSink(Type sinkType) => CreateSink<ILineageSink>(sinkType);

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
    public IPipelineLineageSink? CreatePipelineLineageSink(Type sinkType) => CreateSink<IPipelineLineageSink>(sinkType);

    /// <summary>
    ///     Resolves an optional provider capable of supplying a default pipeline lineage sink (implicit default path).
    /// </summary>
    /// <remarks>
    ///     This is consulted only when no explicit sink (instance or type) is configured and item-level lineage is enabled.
    ///     It allows optional packages (e.g., NPipeline.Lineage) to supply a sensible default without reflection.
    ///     Returns null when no provider is registered or available.
    /// </remarks>
    /// <returns>An <see cref="IPipelineLineageSinkProvider" /> instance or null.</returns>
    public IPipelineLineageSinkProvider? ResolvePipelineLineageSinkProvider() => _serviceProvider.GetService<IPipelineLineageSinkProvider>();

    /// <summary>
    ///     Resolves an optional lineage collector for tracking data lineage.
    /// </summary>
    /// <returns>An <see cref="ILineageCollector" /> instance or null if lineage is not enabled.</returns>
    public ILineageCollector? ResolveLineageCollector() => _serviceProvider.GetService<ILineageCollector>();

    /// <summary>
    ///     Creates a lineage report for the given pipeline execution using <see cref="LineageGenerator" />.
    /// </summary>
    public PipelineLineageReport? CreateLineageReport(string pipelineName, Guid pipelineId, PipelineGraph graph, Guid runId)
        => LineageGenerator.Generate(pipelineName, pipelineId, graph, runId);

    private TSink CreateSink<TSink>(Type sinkType) where TSink : class
    {
        ArgumentNullException.ThrowIfNull(sinkType);

        if (!typeof(TSink).IsAssignableFrom(sinkType))
            throw new InvalidOperationException($"Type '{sinkType.FullName}' does not implement {typeof(TSink).Name}.");

        if (_serviceProvider.GetService(sinkType) is TSink resolved)
        {
            MarkContainerOwned(resolved);
            return resolved;
        }

        return (TSink)ActivatorUtilities.CreateInstance(_serviceProvider, sinkType);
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
