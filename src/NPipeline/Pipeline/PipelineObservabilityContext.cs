using Microsoft.Extensions.Logging;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution;
using NPipeline.Observability;
using NPipeline.Observability.Tracing;

namespace NPipeline.Pipeline;

/// <summary>
///     Observability surface for logging, tracing, metrics, and execution observation.
/// </summary>
public sealed class PipelineObservabilityContext
{
    private IExecutionObserver _executionObserver = NullExecutionObserver.Instance;
    private IExecutionObserver _guardedObserver = NullExecutionObserver.Instance;

    internal PipelineObservabilityContext(
        ILoggerFactory loggerFactory,
        IPipelineTracer tracer,
        IObservabilityFactory observabilityFactory)
    {
        LoggerFactory = loggerFactory;
        Tracer = tracer;
        ObservabilityFactory = observabilityFactory;
        ProcessedItemsCounter = new StatsCounter();
    }

    /// <summary>
    ///     The logger factory for this pipeline run.
    /// </summary>
    public ILoggerFactory LoggerFactory { get; }

    /// <summary>
    ///     The tracer for this pipeline run.
    /// </summary>
    public IPipelineTracer Tracer { get; }

    /// <summary>
    ///     The factory for resolving observability-related components.
    /// </summary>
    public IObservabilityFactory ObservabilityFactory { get; }

    /// <summary>
    ///     Framework-managed processed items counter for the current run.
    /// </summary>
    public StatsCounter ProcessedItemsCounter { get; internal set; }

    /// <summary>
    ///     Execution observer for instrumentation.
    /// </summary>
    /// <remarks>
    ///     An observer cannot fail the run: the runtime logs an exception it throws, and carries on.
    /// </remarks>
    public IExecutionObserver ExecutionObserver
    {
        get => _executionObserver;
        set
        {
            _executionObserver = value ?? NullExecutionObserver.Instance;

            _guardedObserver = _executionObserver is NullExecutionObserver or CompositeExecutionObserver
                ? _executionObserver
                : new CompositeExecutionObserver(LoggerFactory, _executionObserver);
        }
    }

    /// <summary>
    ///     <see cref="ExecutionObserver" />, with every exception it throws logged and swallowed. The runtime raises its
    ///     events through this. The property itself returns what was assigned, because callers read it back.
    /// </summary>
    internal IExecutionObserver GuardedObserver => _guardedObserver;
}
