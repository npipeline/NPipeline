using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using NPipeline.ErrorHandling;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Observability.Logging;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Execution.Services;

/// <summary>
///     Implementation of IErrorHandlingService that provides infrastructure services for pipeline execution including error handling and persistence.
///     <para>
///         This service coordinates error handling operations across the pipeline, implementing retry logic,
///         circuit breaker functionality, and integration with the persistence layer.
///     </para>
/// </summary>
/// <remarks>
///     <para>
///         The ErrorHandlingService is responsible for:
///         - Coordinating retry logic for failed nodes
///         - Implementing circuit breaker pattern to prevent cascading failures
///         - Integrating with the persistence layer for state management
///         - Providing a unified interface for error handling operations
///     </para>
///     <para>
///         Performance considerations:
///         - Avoids retry logic when nodes already implement resilience strategies
///         - Uses efficient pattern matching for error decision handling
///         - Implements circuit breaker with minimal overhead
///         - Provides fast-path execution for successful operations
///     </para>
///     <para>
///         Pattern matching enhancements:
///         - Uses C# switch expressions for efficient error decision handling
///         - Implements pattern-based retry limit enforcement
///         - Leverages tuple patterns for state management
///     </para>
/// </remarks>
public sealed class ErrorHandlingService : IErrorHandlingService
{
    /// <inheritdoc />
    /// <summary>
    ///     Executes a node with retry logic and error handling.
    ///     <para>
    ///         This method implements the core error handling logic, including retry attempts,
    ///         circuit breaker functionality, and integration with the error handler.
    ///     </para>
    /// </summary>
    /// <param name="nodeDef">The definition of node to execute.</param>
    /// <param name="nodeInstance">The instantiated node object.</param>
    /// <param name="graph">The pipeline graph containing node definitions and configuration.</param>
    /// <param name="context">The pipeline execution context.</param>
    /// <param name="executeBody">The execution body to run with retry logic.</param>
    /// <param name="cancellationToken">Cancellation token for the operation.</param>
    /// <returns>A task that represents asynchronous execution.</returns>
    /// <exception cref="NodeExecutionException">Thrown when the node execution fails after all retries.</exception>
    /// <exception cref="CircuitBreakerOpenException">Thrown when a node's open circuit breaker refuses an item attempt.</exception>
    /// <exception cref="RetryExhaustedException">Thrown when all retry attempts are exhausted.</exception>
    /// <exception cref="OperationCanceledException">Thrown when the operation is canceled.</exception>
    /// <remarks>
    ///     <para>
    ///         The error handling process follows these steps:
    ///         1. Check if the node already implements a resilient strategy (skip retry logic if true)
    ///         2. Execute the node with retry logic and circuit breaker functionality
    ///         3. Handle exceptions according to the configured error handling strategy
    ///         4. Throw appropriate exceptions when all retry attempts are exhausted
    ///     </para>
    ///     <para>
    ///         Performance optimizations:
    ///         - Fast-path execution for nodes with resilient strategies
    ///         - Efficient retry limit checking using pattern matching
    ///         - Minimal allocations in the hot path
    ///     </para>
    /// </remarks>
    public async Task ExecuteWithRetriesAsync(
        NodeDefinition nodeDef,
        INode nodeInstance,
        PipelineGraph graph,
        PipelineContext context,
        Func<Task> executeBody,
        CancellationToken cancellationToken)
    {
        try
        {
            await ExecuteWithRetriesInternalAsync(
                nodeDef,
                nodeInstance,
                graph,
                context,
                executeBody,
                cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Preserve cancellation semantics: do not wrap a cancellation of this run in a NodeExecutionException.
            // A cancellation that has nothing to do with the run, such as a client timeout, is classified below.
            throw;
        }
        catch (PipelineExecutionException)
        {
            // Re-throw PipelineExecutionException without wrapping
            throw;
        }
        catch (NodeExecutionException)
        {
            // Re-throw NodeExecutionException without wrapping to avoid double wrapping
            throw;
        }
        catch (Exception ex)
        {
            var cause = FindRetryExhausted(ex) ?? ex;
            throw NodeFailed(context, nodeDef.Id, ex, cause.Message, cause);
        }
    }

    /// <summary>
    ///     Executes the node, and executes it again for as long as the resilience policy answers
    ///     <see cref="ResilienceDecision.Retry" />.
    /// </summary>
    private static async Task ExecuteWithRetriesInternalAsync(
        NodeDefinition nodeDefinition,
        INode node,
        PipelineGraph graph,
        PipelineContext context,
        Func<Task> executeAsync,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(nodeDefinition);
        ArgumentNullException.ThrowIfNull(node);
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(executeAsync);

        var options = context.ExecutionConfiguration.GetResilienceOptions(nodeDefinition.Id);
        var policy = context.ExecutionConfiguration.GetResiliencePolicy(nodeDefinition.Id);

        // Only a node that could be executed again needs to know whether input reached it; the tracking costs a
        // wrapper around each of its inputs.
        var inputFlow = options.NodeRetry.MaxRetries > 0 || policy is not DefaultResiliencePolicy
            ? context.ExecutionConfiguration.TrackInputFlow(nodeDefinition.Id)
            : null;

        // attempt is the 1-based number of the execution being made; retries so far is attempt - 1.
        for (var attempt = 1;; attempt++)
        {
            Exception failure;
            inputFlow?.Reset();

            try
            {
                await executeAsync().ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                // A foreign OperationCanceledException, such as a client timeout, falls in here and is classified
                // like any other failure, so the policy can retry it.
                failure = ex;
            }

            var inputConsumed = inputFlow?.HasFlowed == true;

            var decision = await policy.DecideNodeFailureAsync(new NodeFailure
            {
                Definition = nodeDefinition,
                Node = node,
                Exception = failure,
                Attempt = attempt,
                MaxRetries = options.NodeRetry.MaxRetries,
                IsTransient = options.NodeRetry.Classifier.IsTransient(failure, cancellationToken),
                InputConsumed = inputConsumed,
                Context = context,
            }, cancellationToken).ConfigureAwait(false);

            // Node retry covers setup only. Once the node has read input, executing it again would read a forward-only
            // input from wherever it stopped, or from its start, losing or duplicating items, so a Retry is refused.
            // Transforms recover mid-stream through node restart; sinks and sources through their connector's retries.
            if (decision != ResilienceDecision.Retry || inputConsumed)
            {
                if (attempt > 1 && !(failure is OperationCanceledException && cancellationToken.IsCancellationRequested))
                    ResilienceRuntime.ReportRetryExhausted(context, nodeDefinition.Id, RetryKind.NodeRetry, attempt, failure);

                ThrowFinalFailure(context, nodeDefinition.Id, failure, attempt, cancellationToken);
            }

            var ceiling = ResilienceRuntime.RepeatCeiling(options.NodeRetry.MaxRetries);

            if (attempt > ceiling)
                throw NodeFailed(context, nodeDefinition.Id, failure, failure.Message,
                    ResilienceRuntime.RepeatCeilingExceeded(policy, nodeDefinition.Id, decision, ceiling, failure));

            ResilienceRuntime.ReportRetry(context, nodeDefinition.Id, RetryKind.NodeRetry, attempt, failure);

            var delay = options.NodeRetry.Backoff.DelayFor(attempt);

            if (delay > TimeSpan.Zero)
            {
                var logger = context.Observability.LoggerFactory.CreateLogger(nameof(ErrorHandlingService));
                ErrorHandlingServiceLogMessages.ApplyingRetryDelay(logger, delay.TotalMilliseconds, nodeDefinition.Id, attempt);

                // A cancellation during the delay propagates: the node is not executed again.
                await Task.Delay(delay, options.Time, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    ///     Throws the failure the node ends with once the policy stops retrying it.
    /// </summary>
    /// <param name="context">The run's context.</param>
    /// <param name="nodeId">The node id.</param>
    /// <param name="failure">The last failure.</param>
    /// <param name="attempts">How many times the node was executed.</param>
    /// <param name="cancellationToken">The run's token, which tells a real cancellation from a foreign one.</param>
    [DoesNotReturn]
    private static void ThrowFinalFailure(PipelineContext context, string nodeId, Exception failure, int attempts, CancellationToken cancellationToken)
    {
        // Only a cancellation of this run is rethrown raw. A TaskCanceledException from a client timeout is a
        // failure like any other, so it is wrapped and names its node.
        if (failure is OperationCanceledException && cancellationToken.IsCancellationRequested)
            ExceptionDispatchInfo.Throw(failure);

        // Only a failure that was retried is an exhausted one; a first failure surfaces as itself.
        if (attempts == 1 && failure is PipelineException)
            ExceptionDispatchInfo.Throw(failure);

        if (FindRetryExhausted(failure) is { } innerExhausted)
            throw NodeFailed(context, nodeId, failure, innerExhausted.Message, innerExhausted);

        if (attempts == 1)
            throw NodeFailed(context, nodeId, failure, failure.Message, failure);

        var exhausted = new RetryExhaustedException(nodeId, attempts, failure);
        throw NodeFailed(context, nodeId, failure, exhausted.Message, exhausted);
    }

    /// <summary>
    ///     Finds the retry-exhausted failure in an exception chain. It already names its node and attempts, so it is
    ///     reported as the cause in place of whatever wraps it.
    /// </summary>
    /// <remarks>
    ///     The search ends at a <see cref="NodeExecutionException" />, which is a sub-pipeline's complete report. Reaching
    ///     into it would drop the failure of the node in this pipeline, and the sub-pipeline's node with it.
    /// </remarks>
    private static RetryExhaustedException? FindRetryExhausted(Exception failure)
    {
        for (var current = failure; current is not null and not NodeExecutionException; current = current.InnerException)
        {
            if (current is RetryExhaustedException exhausted)
                return exhausted;
        }

        return null;
    }

    /// <summary>
    ///     Builds the exception a run fails with. It names the node <paramref name="failure" /> came from, which is not
    ///     <paramref name="executingNodeId" /> when that node was only reading from the one that failed.
    /// </summary>
    private static NodeExecutionException NodeFailed(PipelineContext context, string executingNodeId, Exception failure, string message, Exception cause)
    {
        var origins = context.NodeEnvironment.FailureOrigins;
        var nodeId = origins.Find(failure) ?? executingNodeId;
        var exception = new NodeExecutionException(nodeId, message, cause) { PipelineId = context.RunIdentity.PipelineId };

        origins.Record(exception, nodeId);
        return exception;
    }
}
