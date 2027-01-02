using System.Collections.Concurrent;
using System.Diagnostics;
using System.Runtime.CompilerServices;
using NPipeline.Attributes;
using NPipeline.Execution.Caching;
using NPipeline.Execution.CircuitBreaking;
using NPipeline.Graph;
using NPipeline.Lineage;

namespace NPipeline.Pipeline;

/// <summary>
///     Creates pipelines from definitions.
/// </summary>
/// <remarks>
///     A definition marked <see cref="CacheableGraphAttribute" /> is built once and its graph reused, so the per-run
///     cost of <c>Define</c>, the immutable and frozen collections, the child graphs and the full validation rule set
///     is paid on the first run only. Everything else is rebuilt per run exactly as before.
///     <para>
///         The factory also owns the circuit breakers of every definition it builds, one registry per definition type,
///         so a node's breaker state survives from one run to the next for as long as the factory lives. Register the
///         factory as a singleton, as <c>AddNPipeline</c> does, to get that behavior.
///     </para>
/// </remarks>
public sealed class PipelineFactory : IPipelineFactory
{
    /// <summary>
    ///     Upper bound on cached graphs for one definition. A lineage module is normally a singleton, so this is a
    ///     backstop against a caller that churns modules, not an eviction policy: once a definition has this many
    ///     graphs, a run with yet another module rebuilds its graph.
    /// </summary>
    private const int MaxCachedGraphsPerDefinition = 16;

    private static readonly ConcurrentDictionary<Type, bool> CacheableDefinitions = new();

    // Weakly keyed, because a host keeps one factory for its lifetime: a strong entry would keep the assembly of every
    // plugin that ever ran a pipeline loaded. An entry lives exactly as long as its definition type.
    private readonly ConditionalWeakTable<Type, CircuitBreakerRegistry> _circuitBreakers = new();
    private readonly ConditionalWeakTable<Type, ConcurrentDictionary<ILineage, PipelineGraph>> _graphCache = new();
    private readonly ConditionalWeakTable<Type, object> _uncacheableReported = new();

    /// <inheritdoc />
    public Pipeline Create<TDefinition>(PipelineContext context) where TDefinition : IPipelineDefinition, new()
    {
        ArgumentNullException.ThrowIfNull(context);
        return BuildPipeline(new TDefinition(), context);
    }

    /// <inheritdoc />
    public Pipeline Create(IPipelineDefinition definition, PipelineContext context)
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentNullException.ThrowIfNull(context);

        return BuildPipeline(definition, context);
    }

    private Pipeline BuildPipeline(IPipelineDefinition definition, PipelineContext context)
    {
        var pipeline = BuildPipelineCore(definition, context);
        pipeline.CircuitBreakers = _circuitBreakers.GetValue(definition.GetType(), static _ => new CircuitBreakerRegistry());
        return pipeline;
    }

    private Pipeline BuildPipelineCore(IPipelineDefinition definition, PipelineContext context)
    {
        ArgumentNullException.ThrowIfNull(definition);
        ArgumentNullException.ThrowIfNull(context);

        var definitionType = definition.GetType();

        if (!CanCacheGraph(definitionType, context))
            return BuildFresh(definition, context);

        // The graph carries lineage adapters built from the run's lineage module, so a graph built for one module
        // must never be handed to a runner using another. Modules are compared by reference: what matters is that the
        // adapters came from that exact instance, which a module's own Equals cannot speak for.
        var module = context.Lineage.Module;
        var graphs = _graphCache.GetValue(definitionType, static _ => new ConcurrentDictionary<ILineage, PipelineGraph>(ReferenceEqualityComparer.Instance));

        if (graphs.TryGetValue(module, out var cachedGraph))
            return new Pipeline(cachedGraph);

        var pipeline = BuildFresh(definition, context);

        if (IsReusable(definitionType, pipeline) && graphs.Count < MaxCachedGraphsPerDefinition)
            _ = graphs.TryAdd(module, pipeline.Graph);

        return pipeline;
    }

    private static Pipeline BuildFresh(IPipelineDefinition definition, PipelineContext context)
    {
        // Build with the lineage module the run will actually use, so build-time adapters and runtime lineage
        // handling cannot come from different instances.
        var builder = new PipelineBuilder(context.Lineage.Module);

        try
        {
            definition.Define(builder, context);

            // Allow tests / advanced users to supply preconfigured node instances via context. A context-supplied
            // instance wins over one the definition registered, so a test double replaces the real node. An unknown id
            // throws: silently ignoring it would leave the real node running.
            if (context.NodeEnvironment.PreconfiguredNodeInstances.Count > 0)
            {
                foreach (var kvp in context.NodeEnvironment.PreconfiguredNodeInstances)
                {
                    try
                    {
                        _ = builder.SetPreconfiguredNodeInstance(kvp.Key, kvp.Value);
                    }
                    catch (InvalidOperationException ex)
                    {
                        throw new InvalidOperationException(
                            $"{ex.Message} Node ids are the sanitized, lower-case form of the node's name.", ex);
                    }
                }
            }

            return builder.Build();
        }
        catch
        {
            // No pipeline reaches the run, so nothing else will release the instances the definition created. The
            // caller's instances are left alone.
            PipelineBuilder.DisposeBuilderInstances(builder, context.NodeEnvironment.PreconfiguredNodeInstances.Values);
            throw;
        }
    }

    private static bool CanCacheGraph(Type definitionType, PipelineContext context)
    {
        // A context that supplies its own node instances produces a graph specific to that run.
        if (context.NodeEnvironment.PreconfiguredNodeInstances.Count > 0)
            return false;

        return CollectibleAwareCache.GetOrAdd(
            CacheableDefinitions,
            definitionType,
            definitionType.IsCollectible,
            static t => Attribute.IsDefined(t, typeof(CacheableGraphAttribute), false));
    }

    /// <summary>
    ///     Decides whether a freshly built pipeline may be reused by later runs.
    /// </summary>
    /// <remarks>
    ///     Preconfigured node instances and builder disposables are both owned by the run that built them and are
    ///     disposed when it ends, so a graph carrying either would hand the next run disposed objects.
    /// </remarks>
    private bool IsReusable(Type definitionType, Pipeline pipeline)
    {
        if (pipeline.Graph.PreconfiguredNodeInstances.Count == 0 && pipeline.BuilderDisposables.Count == 0)
            return true;

        if (_uncacheableReported.TryAdd(definitionType, definitionType))
        {
            Trace.TraceWarning(
                $"[NPipeline] Pipeline definition '{definitionType.FullName}' is marked [CacheableGraph] but registers node instances at " +
                "definition time, so its graph is rebuilt on every run. Those instances are disposed when their run ends and cannot be " +
                "shared with a later one. Register the node types instead of instances, or remove [CacheableGraph].");
        }

        return false;
    }
}
