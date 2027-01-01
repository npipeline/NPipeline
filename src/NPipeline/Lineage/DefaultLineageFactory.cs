using System.Reflection;
using Microsoft.Extensions.Logging;
using NPipeline.Graph;
using NPipeline.Observability.Logging;

namespace NPipeline.Lineage;

/// <summary>
///     Default implementation of <see cref="ILineageFactory" />, which creates lineage sinks with reflection and supplies
///     loggers to their constructors.
/// </summary>
internal sealed class DefaultLineageFactory : ILineageFactory
{
    private readonly ILoggerFactory _loggerFactory;

    /// <summary>
    ///     Initializes a new instance of the <see cref="DefaultLineageFactory" /> class.
    /// </summary>
    /// <param name="loggerFactory">Supplies the loggers that sink constructors ask for. Defaults to a no-op factory.</param>
    public DefaultLineageFactory(ILoggerFactory? loggerFactory = null)
    {
        _loggerFactory = loggerFactory ?? NullLoggerFactory.Instance;
    }

    /// <summary>
    ///     Creates an instance of the specified lineage sink type.
    /// </summary>
    /// <param name="sinkType">The type of the lineage sink to create.</param>
    /// <returns>The sink.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a lineage sink, has no public constructor this factory can call, or its constructor threw.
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
    /// <returns>The sink.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a pipeline lineage sink, has no public constructor this factory can call, or its constructor threw.
    /// </exception>
    public IPipelineLineageSink? CreatePipelineLineageSink(Type sinkType) => CreateSink<IPipelineLineageSink>(sinkType);

    /// <summary>
    ///     Resolves an optional provider capable of supplying a default pipeline lineage sink (implicit default path).
    /// </summary>
    /// <remarks>
    ///     This is consulted only when no explicit sink (instance or type) is configured and item-level lineage is enabled.
    ///     It allows optional packages (e.g., NPipeline.Extensions.Lineage) to supply a sensible default without reflection.
    ///     Returns null when no provider is registered or available.
    /// </remarks>
    /// <returns>An <see cref="IPipelineLineageSinkProvider" /> instance or null.</returns>
    public IPipelineLineageSinkProvider? ResolvePipelineLineageSinkProvider() =>

        // No DI container available in the default factory; cannot supply a provider.
        // This is expected behavior - lineage sink providers require dependency injection.
        null;

    /// <summary>
    ///     Resolves an optional lineage collector for tracking data lineage.
    /// </summary>
    /// <returns>An <see cref="ILineageCollector" /> instance or null if lineage is not enabled.</returns>
    public ILineageCollector? ResolveLineageCollector() =>

        // No DI container available in the default factory; cannot supply a collector.
        // Lineage collection requires DI registration through services.AddLineageTracking().
        null;

    /// <summary>
    ///     Creates a lineage report for a pipeline run.
    /// </summary>
    /// <param name="pipelineName">The name of the pipeline.</param>
    /// <param name="pipelineId">The pipeline identifier.</param>
    /// <param name="graph">The pipeline graph.</param>
    /// <param name="runId">The run identifier.</param>
    /// <returns>A <see cref="PipelineLineageReport" />, or null if lineage reporting is not available.</returns>
    public PipelineLineageReport? CreateLineageReport(string pipelineName, Guid pipelineId, PipelineGraph graph, Guid runId)
        => null;

    /// <summary>
    ///     Creates an instance of the specified type using reflection.
    /// </summary>
    /// <remarks>
    ///     Uses the public constructor with the most parameters that can all be supplied: loggers (<see cref="ILoggerFactory" />,
    ///     <see cref="ILogger" /> or <see cref="ILogger{TCategoryName}" />) come from this factory's logger factory, and any other
    ///     parameter must be optional. A sink such as <c>LoggingPipelineLineageSink</c>, which takes an optional logger, therefore
    ///     logs through the run's logging rather than a null logger.
    /// </remarks>
    private TSink CreateSink<TSink>(Type sinkType) where TSink : class
    {
        ArgumentNullException.ThrowIfNull(sinkType);

        if (!typeof(TSink).IsAssignableFrom(sinkType))
            throw new InvalidOperationException($"Type '{sinkType.FullName}' does not implement {typeof(TSink).Name}.");

        try
        {
            return (TSink?)CreateInstance(sinkType)
                   ?? throw new InvalidOperationException(
                       $"Type '{sinkType.FullName}' is abstract or has no public constructor that takes only loggers and optional parameters. " +
                       "Pass a sink instance to the builder, or run the pipeline through dependency injection.");
        }
        catch (TargetInvocationException ex) when (ex.InnerException is { } cause)
        {
            throw new InvalidOperationException($"The constructor of '{sinkType.FullName}' threw {cause.GetType().Name}: {cause.Message}", cause);
        }
    }

    private object? CreateInstance(Type type)
    {
        if (type.IsAbstract)
            return null;

        ConstructorInfo? selected = null;
        object?[] selectedArguments = [];

        foreach (var constructor in type.GetConstructors())
        {
            var parameters = constructor.GetParameters();

            if (selected is not null && parameters.Length <= selectedArguments.Length)
                continue;

            var arguments = new object?[parameters.Length];
            var satisfiable = true;

            for (var i = 0; i < parameters.Length && satisfiable; i++)
            {
                satisfiable = TryResolveArgument(parameters[i], out arguments[i]);
            }

            if (satisfiable)
            {
                selected = constructor;
                selectedArguments = arguments;
            }
        }

        return selected?.Invoke(selectedArguments);
    }

    private bool TryResolveArgument(ParameterInfo parameter, out object? value)
    {
        var parameterType = parameter.ParameterType;

        if (parameterType == typeof(ILoggerFactory))
        {
            value = _loggerFactory;
            return true;
        }

        if (parameterType == typeof(ILogger))
        {
            value = _loggerFactory.CreateLogger(parameter.Member.DeclaringType?.FullName ?? nameof(DefaultLineageFactory));
            return true;
        }

        if (parameterType.IsGenericType && parameterType.GetGenericTypeDefinition() == typeof(ILogger<>))
        {
            value = Activator.CreateInstance(typeof(Logger<>).MakeGenericType(parameterType.GetGenericArguments()), _loggerFactory);
            return true;
        }

        if (parameter.HasDefaultValue)
        {
            value = parameter.DefaultValue;
            return true;
        }

        value = null;
        return false;
    }
}
