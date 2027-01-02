using System.Runtime.ExceptionServices;
using NPipeline.ErrorHandling;
using NPipeline.Observability.Logging;
using NPipeline.Pipeline;

namespace NPipeline.Nodes;

/// <summary>
///     A general-purpose node that fans out data to multiple downstream pathways for parallel processing.
///     This allows data to be sent to multiple destinations simultaneously without affecting the main data flow.
///     For sink-specific monitoring, use <see cref="TapNode{T}" /> instead.
/// </summary>
/// <typeparam name="T">The type of data being processed.</typeparam>
/// <remarks>
///     <para>
///         Branch handlers are user-provided delegates that execute in parallel. When a branch handler throws an exception,
///         the behavior depends on the <see cref="ErrorHandlingMode" /> setting:
///     </para>
///     <list type="bullet">
///         <item>
///             <description>
///                 <see cref="BranchErrorHandlingMode.RouteToErrorHandler" /> (default): The item fails with a
///                 <see cref="BranchHandlerException" />, and the node's resilience policy decides what happens to it,
///                 as for any transform: retry, skip, dead-letter, or fail.
///             </description>
///         </item>
///         <item>
///             <description>
///                 <see cref="BranchErrorHandlingMode.CollectAndThrow" />: As above, but the item fails with an
///                 <see cref="AggregateException" /> that holds the exception of every handler that failed.
///             </description>
///         </item>
///         <item>
///             <description>
///                 <see cref="BranchErrorHandlingMode.LogAndContinue" />: Exceptions are logged but swallowed,
///                 allowing the pipeline to continue. Use with caution.
///             </description>
///         </item>
///     </list>
///     <para>
///         Every handler runs to completion, whether or not another one fails. An item retry runs only the handlers
///         that failed, so a handler that succeeded does not see the item again. A node restart runs all of them again
///         for the items in flight.
///     </para>
/// </remarks>
public sealed class BranchNode<T> : TransformNode<T, T>, IPartialRetryTransform<T, T>
{
    private readonly List<Func<T, CancellationToken, Task>> _outputHandlers = [];
    private readonly object _syncLock = new();
    private volatile Func<T, CancellationToken, Task>[]? _frozen;
    private volatile ActivityNameCache? _activityNames;

    /// <summary>
    ///     Gets or sets the error handling mode for branch handler exceptions.
    ///     Defaults to <see cref="BranchErrorHandlingMode.RouteToErrorHandler" />.
    /// </summary>
    public BranchErrorHandlingMode ErrorHandlingMode { get; set; } = BranchErrorHandlingMode.RouteToErrorHandler;

    /// <summary>
    ///     Adds an output pathway to this branch node.
    /// </summary>
    /// <param name="outputHandler">
    ///     An async function that processes the data item. It can't be cancelled, so a run that is stopping waits for it. For
    ///     a handler that can take a while, use the overload that receives a <see cref="CancellationToken" />.
    /// </param>
    public void AddOutput(Func<T, Task> outputHandler)
    {
        ArgumentNullException.ThrowIfNull(outputHandler);
        AddOutput((item, _) => outputHandler(item));
    }

    /// <summary>
    ///     Adds an output pathway to this branch node.
    /// </summary>
    /// <param name="outputHandler">
    ///     An async function that processes the data item. Its token is cancelled when the run is stopping.
    /// </param>
    public void AddOutput(Func<T, CancellationToken, Task> outputHandler)
    {
        ArgumentNullException.ThrowIfNull(outputHandler);

        lock (_syncLock)
        {
            if (_frozen is not null)
                throw new InvalidOperationException("Cannot add handlers after execution has begun.");

            _outputHandlers.Add(outputHandler);
            _activityNames = null;
        }
    }

    /// <inheritdoc />
    public override ValueTask<T> TransformAsync(T item, PipelineContext context, CancellationToken cancellationToken) =>
        RunHandlersAsync(item, null, context, cancellationToken);

    ValueTask<T> IPartialRetryTransform<T, T>.RetryAsync(T item, Exception previousFailure, PipelineContext context, CancellationToken cancellationToken) =>
        RunHandlersAsync(item, FailedBranches(previousFailure), context, cancellationToken);

    /// <summary>
    ///     Runs the handlers at the indexes in <paramref name="only" />, or every handler when it is null, and returns the
    ///     item unchanged.
    /// </summary>
    private async ValueTask<T> RunHandlersAsync(T item, IReadOnlyList<int>? only, PipelineContext context, CancellationToken cancellationToken)
    {
        var handlers = _frozen ?? Freeze();
        var count = only?.Count ?? handlers.Length;

        if (count == 0)
            return item;

        if (count == 1 && ErrorHandlingMode != BranchErrorHandlingMode.CollectAndThrow)
        {
            await RunHandlerAsync(handlers, only?[0] ?? 0, item, context, cancellationToken).ConfigureAwait(false);
            return item;
        }

        var branchTasks = new Task[count];

        for (var i = 0; i < count; i++)
            branchTasks[i] = RunHandlerAsync(handlers, only?[i] ?? i, item, context, cancellationToken);

        try
        {
            await Task.WhenAll(branchTasks).ConfigureAwait(false);
        }
        catch
        {
            await ThrowFailuresAsync(branchTasks, context).ConfigureAwait(false);
        }

        return item;
    }

    private static IReadOnlyList<int>? FailedBranches(Exception failure)
    {
        return failure switch
        {
            BranchHandlerException branch => branch.FailedBranchIndexes,
            AggregateException aggregate when aggregate.InnerExceptions.All(static e => e is BranchHandlerException) =>
                [.. aggregate.InnerExceptions.Select(static e => ((BranchHandlerException)e).BranchIndex)],
            _ => null,
        };
    }

    private Func<T, CancellationToken, Task>[] Freeze()
    {
        lock (_syncLock)
        {
            // AddOutput refuses to run once _frozen is set, so this is the only place the array is built.
            return _frozen ??= [.. _outputHandlers];
        }
    }

    /// <summary>
    ///     Throws what the finished branches failed with, as the error handling mode asks.
    /// </summary>
    private async Task ThrowFailuresAsync(Task[] branchTasks, PipelineContext context)
    {
        // Each failing branch faulted its own task, so the failures are gathered only when there are any: the
        // common, successful path allocates nothing beyond the task array.
        List<BranchHandlerException> failures = [];

        foreach (var task in branchTasks)
        {
            // A cancellation of this run, or anything other than a handler failure, propagates as it is.
            if (task.IsCanceled || task.Exception?.InnerException is { } other && other is not BranchHandlerException)
                await task.ConfigureAwait(false);

            if (task.Exception?.InnerException is BranchHandlerException failure)
                failures.Add(failure);
        }

        if (ErrorHandlingMode == BranchErrorHandlingMode.CollectAndThrow)
            throw new AggregateException("One or more branch handlers failed.", failures);

        // The item fails with one exception, so the others are logged here or nobody would see them.
        foreach (var failure in failures.Skip(1))
            LogBranchException(failure, context, "Another handler failed for the same item, and the item fails with that exception.");

        var first = failures[0];
        first.FailedBranchIndexes = [.. failures.Select(static f => f.BranchIndex)];
        ExceptionDispatchInfo.Throw(first);
    }

    private async Task RunHandlerAsync(
        Func<T, CancellationToken, Task>[] handlers,
        int branchIndex,
        T item,
        PipelineContext context,
        CancellationToken cancellationToken)
    {
        var branchActivity = context.Observability.Tracer.StartActivity(GetActivityNames(context)[branchIndex]);

        try
        {
            await handlers[branchIndex](item, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            var failure = new BranchHandlerException(ResolveNodeId(context), branchIndex, item, ex);

            if (ErrorHandlingMode != BranchErrorHandlingMode.LogAndContinue)
                throw failure;

            LogBranchException(failure, context);
        }
        finally
        {
            branchActivity.Dispose();
        }
    }

    /// <summary>
    ///     Returns the activity name per branch, cached until the frozen handler set or the resolved node id changes.
    /// </summary>
    private string[] GetActivityNames(PipelineContext context)
    {
        // The hot path takes no lock: the cached arrays are only replaced, never mutated, and the node id is fixed for
        // a run. A mismatch rebuilds outside the lock and publishes the new array with a single reference store.
        var nodeId = ResolveNodeId(context);

        // One immutable holder, read once: two runs sharing this instance under different node ids cannot pair one
        // run's id with the other run's names.
        if (_activityNames is { } cached && cached.NodeId == nodeId)
            return cached.Names;

        var count = _frozen?.Length ?? _outputHandlers.Count;
        var built = new string[count];

        for (var i = 0; i < count; i++)
            built[i] = $"Branch_{nodeId}_{i}";

        _activityNames = new ActivityNameCache(nodeId, built);
        return built;
    }

    /// <summary>
    ///     The id this node is running as, for tracing and for the exceptions it raises.
    /// </summary>
    /// <remarks>
    ///     Falls back to the type name when the node is not attached to a pipeline, which is the case when a branch
    ///     node is exercised directly in a test.
    /// </remarks>
    private string ResolveNodeId(PipelineContext context) =>
        context.NodeEnvironment.TryGetNodeId(this, out var nodeId)
            ? nodeId
            : nameof(BranchNode<T>);

    private void LogBranchException(BranchHandlerException branchException, PipelineContext context, string? additionalMessage = null)
    {
        var logger = context.Observability.LoggerFactory.CreateLogger(typeof(BranchNode<T>).FullName ?? typeof(BranchNode<T>).Name);

        if (additionalMessage is not null)
        {
            BranchNodeLogMessages.BranchHandlerExceptionWithMessage(
                logger,
                branchException.InnerException!,
                branchException.BranchIndex,
                branchException.NodeId,
                additionalMessage);
        }
        else
        {
            BranchNodeLogMessages.BranchHandlerException(
                logger,
                branchException.InnerException!,
                branchException.BranchIndex,
                branchException.NodeId);
        }
    }

    private sealed record ActivityNameCache(string NodeId, string[] Names);
}

/// <summary>
///     Specifies how a <see cref="BranchNode{T}" /> handles exceptions from branch handlers.
/// </summary>
public enum BranchErrorHandlingMode
{
    /// <summary>
    ///     Fail the item with a <see cref="BranchHandlerException" />, and let the configured
    ///     <see cref="Reliability.IResiliencePolicy" /> decide what happens to it, as for any other transform.
    ///     This is the default and recommended mode.
    /// </summary>
    RouteToErrorHandler,

    /// <summary>
    ///     Fail the item with an <see cref="AggregateException" /> that holds the exception of every handler that failed.
    ///     Use this when the policy, or the reader of a dead letter, needs every failure and not only the first.
    /// </summary>
    CollectAndThrow,

    /// <summary>
    ///     Log exceptions but continue processing without propagating them.
    ///     Use with caution as this can hide errors. Consider using <see cref="RouteToErrorHandler" /> instead.
    /// </summary>
    LogAndContinue,
}
