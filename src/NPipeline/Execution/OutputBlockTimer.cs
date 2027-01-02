using System.Diagnostics;
using NPipeline.Observability;

namespace NPipeline.Execution;

/// <summary>
///     Measures how long a node's output waits for its reader, and adds it to the node's output-block time. A lazy node
///     does nothing between handing over one item and being asked for the next, so that time is the reader's work.
/// </summary>
/// <remarks>
///     A mutable struct: keep it in a field or a local that is not read-only. Does nothing for a node that is not observed.
/// </remarks>
internal struct OutputBlockTimer
{
    private readonly IAutoObservabilityScope _scope;
    private long _blockedSince;

    /// <param name="scope">The node's observability scope.</param>
    /// <param name="blockedSince">
    ///     When the output became ready to read, as a <see cref="Stopwatch" /> timestamp, or 0 if it isn't waiting yet.
    ///     The wait before the first read counts too: another node may be slow to start.
    /// </param>
    public OutputBlockTimer(IAutoObservabilityScope scope, long blockedSince = 0)
    {
        _scope = scope;

        _blockedSince = ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope)
            ? 0
            : blockedSince;
    }

    /// <summary>
    ///     Call just before handing an item over.
    /// </summary>
    public void Start()
    {
        if (!ReferenceEquals(_scope, NodeExecutionScopeRegistry.NullScope))
            _blockedSince = Stopwatch.GetTimestamp();
    }

    /// <summary>
    ///     Call when asked for the next item, and when the reader leaves. Does nothing if no wait is being measured.
    /// </summary>
    public void Stop()
    {
        if (_blockedSince == 0)
            return;

        _scope.AddOutputBlock(Stopwatch.GetElapsedTime(_blockedSince));
        _blockedSince = 0;
    }
}
