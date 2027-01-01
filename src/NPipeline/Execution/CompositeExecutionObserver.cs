using Microsoft.Extensions.Logging;
using NPipeline.Observability.Logging;

namespace NPipeline.Execution;

/// <summary>
///     Composite implementation of <see cref="IExecutionObserver" /> that aggregates multiple observers.
///     Allows subscribing multiple observers to pipeline execution events without requiring wrapper code.
/// </summary>
/// <remarks>
///     This observer forwards all events to each contained observer in sequence.
///     Null entries in the observers array are silently skipped.
///     If an observer throws an exception, the exception is logged and the remaining observers are still notified.
///     This resilience ensures that one misbehaving observer doesn't break the entire pipeline's observability.
/// </remarks>
public sealed class CompositeExecutionObserver : IExecutionObserver
{
    private readonly ILogger _logger;
    private readonly IExecutionObserver[] _observers;

    /// <summary>
    ///     Initializes a new instance of the <see cref="CompositeExecutionObserver" /> class.
    /// </summary>
    /// <param name="observers">The observers to aggregate. Null entries are filtered out.</param>
    public CompositeExecutionObserver(params IExecutionObserver[] observers)
        : this(null, observers)
    {
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="CompositeExecutionObserver" /> class with logging support.
    /// </summary>
    /// <param name="loggerFactory">Optional logger factory used for diagnostics.</param>
    /// <param name="observers">The observers to aggregate. Null entries are filtered out.</param>
    public CompositeExecutionObserver(ILoggerFactory? loggerFactory, params IExecutionObserver[] observers)
    {
        // Filter out null entries to ensure we never try to invoke null references
        _observers = (observers ?? Array.Empty<IExecutionObserver>())
            .Where(o => o is not null)
            .ToArray();

        Observers = Array.AsReadOnly(_observers);
        _logger = (loggerFactory ?? NullLoggerFactory.Instance).CreateLogger(nameof(CompositeExecutionObserver));
    }

    /// <summary>
    ///     The observers events are forwarded to, in the order they are notified.
    /// </summary>
    public IReadOnlyList<IExecutionObserver> Observers { get; }

    /// <summary>
    ///     Returns one observer that notifies every observer in <paramref name="observers" />: the observer itself when
    ///     there is only one, and null when there are none.
    /// </summary>
    internal static IExecutionObserver? Combine(IEnumerable<IExecutionObserver> observers, ILoggerFactory? loggerFactory)
    {
        var list = observers as IReadOnlyList<IExecutionObserver> ?? observers.ToArray();

        return list.Count switch
        {
            0 => null,
            1 => list[0],
            _ => new CompositeExecutionObserver(loggerFactory, [.. list]),
        };
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnNodeStarted(NodeExecutionStarted e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnNodeStarted(e);
            }
            catch (Exception ex)
            {
                // Log the failure but continue notifying remaining observers
                LogObserverFailure(observer, nameof(OnNodeStarted), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnNodeCompleted(NodeExecutionCompleted e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnNodeCompleted(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnNodeCompleted), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnNodeDataflowCompleted(NodeDataflowCompleted e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnNodeDataflowCompleted(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnNodeDataflowCompleted), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnRetry(NodeRetryEvent e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnRetry(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnRetry), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnRetryExhausted(RetryExhaustedEvent e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnRetryExhausted(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnRetryExhausted), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnCircuitStateChanged(CircuitStateChangedEvent e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnCircuitStateChanged(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnCircuitStateChanged), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnDrop(QueueDropEvent e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnDrop(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnDrop), ex);
            }
        }
    }

    /// <summary>
    ///     Forwards the event to all aggregated observers.
    /// </summary>
    public void OnQueueMetrics(QueueMetricsEvent e)
    {
        foreach (var observer in _observers)
        {
            try
            {
                observer.OnQueueMetrics(e);
            }
            catch (Exception ex)
            {
                LogObserverFailure(observer, nameof(OnQueueMetrics), ex);
            }
        }
    }

    /// <summary>
    ///     Logs observer failures using the standard diagnostics mechanism.
    ///     This ensures observability issues don't break the pipeline.
    /// </summary>
    private void LogObserverFailure(IExecutionObserver observer, string methodName, Exception ex)
    {
        try
        {
            CompositeExecutionObserverLogMessages.ObserverFailure(_logger, observer.GetType().Name, methodName, ex);
        }
        catch
        {
            // A failing logger has nowhere to report to.
        }
    }
}
