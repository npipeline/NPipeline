using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using NPipeline.Pipeline;

namespace NPipeline.Lineage.DependencyInjection;

/// <summary>
///     Provides extension methods for setting up NPipeline lineage services in an <see cref="IServiceCollection" />.
/// </summary>
/// <remarks>
///     The default logging sink needs logging registered (<c>services.AddLogging()</c> or a host); without it, it logs to a
///     null logger.
/// </remarks>
public static class LineageServiceCollectionExtensions
{
    /// <summary>
    ///     Adds NPipeline lineage services with default logging sinks.
    /// </summary>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineage(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        return services.AddNPipelineLineage<LoggingPipelineLineageSink>();
    }

    /// <summary>
    ///     Adds NPipeline lineage services without choosing a pipeline lineage sink.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Registers the lineage collector and the lineage service, so pipelines can track item-level lineage and a
    ///         tool can read it from <see cref="ILineageCollector" />. Unlike <c>AddNPipelineLineage</c>, it registers no
    ///         default <see cref="IPipelineLineageSink" />: a run reports its pipeline lineage only to a sink the
    ///         pipeline or the app configures.
    ///     </para>
    ///     <para>
    ///         Safe to combine with <c>AddNPipelineLineage</c>, in either order: the app's sink choice is kept.
    ///     </para>
    /// </remarks>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineageCore(this IServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.TryAddScoped<ILineageCollector, LineageCollector>();
        RegisterLineageService(services);

        return services;
    }

    /// <summary>
    ///     Adds NPipeline lineage services with a specified pipeline lineage sink type.
    /// </summary>
    /// <typeparam name="TPipelineLineageSink">The type of the pipeline lineage sink.</typeparam>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineage<TPipelineLineageSink>(this IServiceCollection services)
        where TPipelineLineageSink : class, IPipelineLineageSink
    {
        ArgumentNullException.ThrowIfNull(services);

        // Register the lineage collector as scoped (per pipeline run)
        services.TryAddScoped<ILineageCollector, LineageCollector>();

        // Register the pipeline lineage sink as scoped (per pipeline run)
        services.TryAddScoped<IPipelineLineageSink, TPipelineLineageSink>();

        RegisterCoreLineageServices(services);

        return services;
    }

    /// <summary>
    ///     Adds NPipeline lineage services using a factory delegate for creating the pipeline lineage sink.
    /// </summary>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <param name="pipelineLineageSinkFactory">A factory delegate to create the pipeline lineage sink.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineage(
        this IServiceCollection services,
        Func<IServiceProvider, IPipelineLineageSink> pipelineLineageSinkFactory)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(pipelineLineageSinkFactory);

        // Register the lineage collector as scoped (per pipeline run)
        services.TryAddScoped<ILineageCollector, LineageCollector>();

        // Register the pipeline lineage sink as scoped (per pipeline run) using factory delegate
        services.TryAddScoped<IPipelineLineageSink>(pipelineLineageSinkFactory);

        RegisterCoreLineageServices(services);

        return services;
    }

    /// <summary>
    ///     Adds NPipeline lineage services with a custom collector implementation.
    /// </summary>
    /// <typeparam name="TLineageCollector">The type of the lineage collector.</typeparam>
    /// <typeparam name="TPipelineLineageSink">The type of the pipeline lineage sink.</typeparam>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineage<TLineageCollector, TPipelineLineageSink>(
        this IServiceCollection services)
        where TLineageCollector : class, ILineageCollector
        where TPipelineLineageSink : class, IPipelineLineageSink
    {
        ArgumentNullException.ThrowIfNull(services);

        // Register the custom lineage collector
        services.TryAddScoped<ILineageCollector, TLineageCollector>();

        // Register the pipeline lineage sink as scoped (per pipeline run)
        services.TryAddScoped<IPipelineLineageSink, TPipelineLineageSink>();

        RegisterCoreLineageServices(services);

        return services;
    }

    /// <summary>
    ///     Adds NPipeline lineage services with a custom collector implementation using a factory delegate.
    /// </summary>
    /// <typeparam name="TPipelineLineageSink">The type of the pipeline lineage sink.</typeparam>
    /// <param name="services">The <see cref="IServiceCollection" /> to add the services to.</param>
    /// <param name="collectorFactory">A factory delegate to create the lineage collector.</param>
    /// <returns>The <see cref="IServiceCollection" /> so that additional calls can be chained.</returns>
    public static IServiceCollection AddNPipelineLineage<TPipelineLineageSink>(
        this IServiceCollection services,
        Func<IServiceProvider, ILineageCollector> collectorFactory)
        where TPipelineLineageSink : class, IPipelineLineageSink
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(collectorFactory);

        // Register the lineage collector using factory delegate
        services.TryAddScoped<ILineageCollector>(collectorFactory);

        // Register the pipeline lineage sink as scoped (per pipeline run)
        services.TryAddScoped<IPipelineLineageSink, TPipelineLineageSink>();

        RegisterCoreLineageServices(services);

        return services;
    }

    /// <summary>
    ///     Registers the shared core services used by all lineage configurations.
    /// </summary>
    private static void RegisterCoreLineageServices(IServiceCollection services)
    {
        RegisterLineageService(services);

        // Register the default pipeline lineage sink provider
        services.TryAddScoped<IPipelineLineageSinkProvider, DefaultPipelineLineageSinkProvider>();
    }

    /// <summary>
    ///     Replaces the core null lineage services with the real ones, once.
    /// </summary>
    private static void RegisterLineageService(IServiceCollection services)
    {
        if (services.Any(static d => d.ServiceType == typeof(ILineage) && d.ImplementationType == typeof(LineageService)))
            return;

        // Replace the core DiHandlerFactory (which returns null for lineage report)
        // with DiLineageFactory (which delegates to LineageGenerator).
        services.AddScoped<ILineageFactory, DiLineageFactory>();

        // Replace the core null lineage module/service with the real one. It holds no state, and a cached graph is reused
        // only with the module it was built with, so one instance serves every scope.
        services.AddSingleton<ILineage, LineageService>();

        // A builder resolved from the container gets the same module the runner will use, so build-time lineage adapters
        // and runtime lineage handling always come from one instance.
        services.AddTransient(sp => new PipelineBuilder(sp.GetRequiredService<ILineage>()));
    }
}
