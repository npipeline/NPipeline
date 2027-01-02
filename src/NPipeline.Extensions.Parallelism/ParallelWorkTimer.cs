using System.Diagnostics;
using NPipeline.Execution;
using NPipeline.Observability;

namespace NPipeline.Extensions.Parallelism;

/// <summary>
///     Measures how long a parallel node is busy: the time during which at least one worker has an item. Time in which
///     several workers are busy counts once, so the node's work time can be compared with its elapsed time.
/// </summary>
/// <remarks>
///     A worker stays busy from one item to the next while more are queued, so a busy node takes the lock about ten times a
///     second rather than once per item.
/// </remarks>
internal sealed class ParallelWorkTimer
{
    private static readonly long ReportInterval = Stopwatch.Frequency / 10;

    private readonly object _gate = new();
    private readonly IAutoObservabilityScope _scope;
    private int _busyWorkers;
    private long _unreportedSince;

    private ParallelWorkTimer(IAutoObservabilityScope scope)
    {
        _scope = scope;
    }

    /// <summary>
    ///     Returns a timer for the node, or null when nothing observes it.
    /// </summary>
    public static ParallelWorkTimer? Create(IAutoObservabilityScope scope)
    {
        if (ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope))
            return null;

        // A node that reports no work at all is taken to have worked the whole time it ran.
        scope.AddWork(TimeSpan.Zero);
        return new ParallelWorkTimer(scope);
    }

    /// <summary>
    ///     A worker has something to do.
    /// </summary>
    public void Begin()
    {
        lock (_gate)
        {
            if (_busyWorkers++ == 0)
                Volatile.Write(ref _unreportedSince, Stopwatch.GetTimestamp());
        }
    }

    /// <summary>
    ///     A worker has run out of input, or is waiting for room in the output buffer.
    /// </summary>
    public void End()
    {
        lock (_gate)
        {
            ReportLocked();
            _busyWorkers--;
        }
    }

    /// <summary>
    ///     A busy worker has finished an item. Keeps the node's work time current for anything that reads it during the run.
    /// </summary>
    public void ItemDone()
    {
        if (Stopwatch.GetTimestamp() - Volatile.Read(ref _unreportedSince) >= ReportInterval)
            Report();
    }

    /// <summary>
    ///     Reports the work done so far.
    /// </summary>
    public void Report()
    {
        lock (_gate)
        {
            ReportLocked();
        }
    }

    private void ReportLocked()
    {
        if (_busyWorkers == 0)
            return;

        var now = Stopwatch.GetTimestamp();
        _scope.AddWork(Stopwatch.GetElapsedTime(_unreportedSince, now));
        Volatile.Write(ref _unreportedSince, now);
    }
}
