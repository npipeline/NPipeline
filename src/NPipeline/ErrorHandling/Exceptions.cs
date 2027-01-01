using NPipeline.Execution;
using NPipeline.Nodes;

namespace NPipeline.ErrorHandling;

/// <summary>
///     Base exception type for all pipeline execution errors.
///     See <see href="~/docs/reference/api/exceptions.md#pipelineexception" /> for detailed documentation.
/// </summary>
public abstract class PipelineException : Exception
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="PipelineException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    protected PipelineException(string message) : base(message)
    {
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="PipelineException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    protected PipelineException(string message, Exception innerException) : base(message, innerException)
    {
    }
}

/// <summary>
///     Exception thrown when a node encounters an error during execution.
///     See <see href="~/docs/reference/api/exceptions.md#nodeexecutionexception" /> for detailed documentation.
/// </summary>
/// <remarks>
///     When the failing node runs in a sub-pipeline, the parent run throws the sub-pipeline's exception as it is, so
///     <see cref="NodeId" /> names a node of the sub-pipeline and <see cref="PipelineId" /> tells the two apart.
/// </remarks>
public sealed class NodeExecutionException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="NodeExecutionException" /> class with the node ID and error message.
    /// </summary>
    /// <param name="nodeId">The ID of the node that failed.</param>
    /// <param name="message">The error message describing the failure.</param>
    public NodeExecutionException(string nodeId, string message) : base($"Node '{nodeId}' execution failed: {message}")
    {
        NodeId = nodeId;
        ErrorCode = "NODE_EXECUTION_ERROR";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="NodeExecutionException" /> class with the node ID, error message,
    ///     and inner exception.
    /// </summary>
    /// <param name="nodeId">The ID of the node that failed.</param>
    /// <param name="message">The error message describing the failure.</param>
    /// <param name="innerException">The exception that caused the node to fail.</param>
    public NodeExecutionException(string nodeId, string message, Exception innerException)
        : base($"Node '{nodeId}' execution failed: {message}", innerException)
    {
        NodeId = nodeId;
        ErrorCode = "NODE_EXECUTION_ERROR";
    }

    /// <summary>
    ///     Gets the ID of the node that failed: the one that threw, not the sink that was reading from it at the time.
    /// </summary>
    public string NodeId { get; }

    /// <summary>
    ///     Gets the <see cref="Pipeline.PipelineRunIdentityContext.PipelineId" /> of the run the node belongs to, or
    ///     <see langword="null" /> when the exception was not raised by a run.
    /// </summary>
    public Guid? PipelineId { get; init; }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when a pipeline encounters an error during execution.
///     See <see href="~/docs/reference/api/exceptions.md#pipelineexecutionexception" /> for detailed documentation.
/// </summary>
public sealed class PipelineExecutionException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="PipelineExecutionException" /> class.
    /// </summary>
    public PipelineExecutionException() : base("Pipeline execution failed.")
    {
        ErrorCode = "PIPELINE_EXECUTION_ERROR";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="PipelineExecutionException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public PipelineExecutionException(string message) : base($"Pipeline execution failed: {message}")
    {
        ErrorCode = "PIPELINE_EXECUTION_ERROR";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="PipelineExecutionException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public PipelineExecutionException(string message, Exception innerException) : base($"Pipeline execution failed: {message}", innerException)
    {
        ErrorCode = "PIPELINE_EXECUTION_ERROR";
    }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when all retry attempts have been exhausted.
///     See <see href="~/docs/reference/api/exceptions.md#retryexhaustedexception" /> for detailed documentation.
/// </summary>
public sealed class RetryExhaustedException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="RetryExhaustedException" /> class.
    /// </summary>
    public RetryExhaustedException() : base("Retry attempts exhausted.")
    {
        ErrorCode = ErrorCodes.RetryLimitExhausted;
        NodeId = string.Empty;
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="RetryExhaustedException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public RetryExhaustedException(string message) : base(message)
    {
        ErrorCode = ErrorCodes.RetryLimitExhausted;
        NodeId = string.Empty;
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="RetryExhaustedException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public RetryExhaustedException(string message, Exception innerException) : base(message, innerException)
    {
        ErrorCode = ErrorCodes.RetryLimitExhausted;
        NodeId = string.Empty;
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="RetryExhaustedException" /> class with the node ID, attempt count, and last exception.
    /// </summary>
    /// <param name="nodeId">The ID of the node that exhausted its retry attempts.</param>
    /// <param name="attemptCount">The total number of attempts made.</param>
    /// <param name="lastException">The last exception that occurred during the final retry attempt.</param>
    public RetryExhaustedException(string nodeId, int attemptCount, Exception lastException)
        : base(ErrorMessages.RetryLimitExhausted(nodeId, attemptCount), lastException)
    {
        NodeId = nodeId;
        AttemptCount = attemptCount;
        ErrorCode = ErrorCodes.RetryLimitExhausted;
    }

    /// <summary>
    ///     Gets the ID of the node that exhausted its retry attempts.
    /// </summary>
    public string NodeId { get; }

    /// <summary>
    ///     Gets the total number of attempts made.
    /// </summary>
    public int AttemptCount { get; }

    /// <summary>
    ///     Gets the error code associated with this exception: <see cref="ErrorCodes.RetryLimitExhausted" /> (NP0311).
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when the circuit breaker is open and blocks execution.
///     See <see href="~/docs/reference/api/exceptions.md#circuitbreakeropenexception" /> for detailed documentation.
/// </summary>
public sealed class CircuitBreakerOpenException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="CircuitBreakerOpenException" /> class.
    /// </summary>
    public CircuitBreakerOpenException() : base("Circuit breaker is open and blocking execution.")
    {
        ErrorCode = "CIRCUIT_BREAKER_OPEN";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="CircuitBreakerOpenException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public CircuitBreakerOpenException(string message) : base(message)
    {
        ErrorCode = "CIRCUIT_BREAKER_OPEN";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="CircuitBreakerOpenException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public CircuitBreakerOpenException(string message, Exception innerException) : base(message, innerException)
    {
        ErrorCode = "CIRCUIT_BREAKER_OPEN";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="CircuitBreakerOpenException" /> class for an attempt the node's
    ///     breaker refused.
    /// </summary>
    /// <param name="nodeId">The node whose breaker refused the attempt.</param>
    /// <param name="state">The breaker's state when it refused.</param>
    /// <param name="message">The message that describes the error.</param>
    public CircuitBreakerOpenException(string nodeId, CircuitState state, string message) : base(message)
    {
        NodeId = nodeId;
        State = state;
        ErrorCode = "CIRCUIT_BREAKER_OPEN";
    }

    /// <summary>
    ///     The node whose breaker refused the attempt, when known.
    /// </summary>
    public string? NodeId { get; }

    /// <summary>
    ///     The breaker's state when it refused the attempt: <see cref="CircuitState.Open" />, or
    ///     <see cref="CircuitState.HalfOpen" /> with every probe slot in use.
    /// </summary>
    public CircuitState State { get; } = CircuitState.Open;

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when a resilience policy dead-letters an item but the pipeline has no dead-letter sink.
/// </summary>
/// <remarks>
///     Dropping the item instead would lose data silently, so the node fails. The exception that caused the item to
///     be dead-lettered is the <see cref="Exception.InnerException" />.
/// </remarks>
public sealed class DeadLetterSinkNotConfiguredException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="DeadLetterSinkNotConfiguredException" /> class.
    /// </summary>
    /// <param name="nodeId">The ID of the node whose item was dead-lettered.</param>
    /// <param name="itemException">The exception that caused the item to be dead-lettered.</param>
    public DeadLetterSinkNotConfiguredException(string nodeId, Exception itemException)
        : base(ErrorMessages.DeadLetterSinkNotConfigured(nodeId), itemException)
    {
        NodeId = nodeId;
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="DeadLetterSinkNotConfiguredException" /> class for a node
    ///     whose resilience options dead-letter failed items, found before the pipeline ran.
    /// </summary>
    /// <param name="nodeId">The ID of the node configured to dead-letter.</param>
    public DeadLetterSinkNotConfiguredException(string nodeId)
        : base(ErrorMessages.DeadLetterSinkNotConfiguredForOptions(nodeId))
    {
        NodeId = nodeId;
    }

    private DeadLetterSinkNotConfiguredException(string nodeId, string message)
        : base(message)
    {
        NodeId = nodeId;
    }

    /// <summary>
    ///     Gets the ID of the node whose item was dead-lettered.
    /// </summary>
    public string NodeId { get; }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode => ErrorCodes.DeadLetterSinkNotConfigured;

    /// <summary>
    ///     Creates the exception for a one-to-one join that dead-letters duplicate keys, found before the join read any item.
    /// </summary>
    internal static DeadLetterSinkNotConfiguredException ForDuplicateJoinKeys(string nodeId) =>
        new(nodeId, ErrorMessages.DeadLetterSinkNotConfiguredForDuplicateKeys(nodeId));
}

/// <summary>
///     The error recorded with an item that a one-to-one join dead-lettered because its key was a duplicate.
/// </summary>
/// <remarks>
///     A one-to-one join does not throw this exception. It is the <see cref="DeadLetterEnvelope.Error" /> of the envelope sent to
///     the dead-letter sink when <see cref="DuplicateKeyPolicy.DeadLetter" /> is configured.
/// </remarks>
public sealed class DuplicateJoinKeyException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="DuplicateJoinKeyException" /> class.
    /// </summary>
    /// <param name="nodeId">The ID of the join node.</param>
    /// <param name="key">The duplicate key.</param>
    /// <param name="side">The input the duplicate arrived on.</param>
    public DuplicateJoinKeyException(string nodeId, object key, JoinInputSide side)
        : base(ErrorMessages.DuplicateJoinKey(nodeId, key, side == JoinInputSide.Left ? "left" : "right"))
    {
        NodeId = nodeId;
        Key = key;
        Side = side;
    }

    /// <summary>
    ///     Gets the ID of the join node.
    /// </summary>
    public string NodeId { get; }

    /// <summary>
    ///     Gets the duplicate key.
    /// </summary>
    public object Key { get; }

    /// <summary>
    ///     Gets the input the duplicate arrived on.
    /// </summary>
    public JoinInputSide Side { get; }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode => ErrorCodes.DuplicateJoinKey;
}

/// <summary>
///     Exception thrown when a node restart is requested.
///     See <see href="~/docs/reference/api/exceptions.md#noderestartexception" /> for detailed documentation.
/// </summary>
public sealed class NodeRestartException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="NodeRestartException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public NodeRestartException(string message) : base(message)
    {
        ErrorCode = "NODE_RESTART";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="NodeRestartException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public NodeRestartException(string message, Exception innerException) : base(message, innerException)
    {
        ErrorCode = "NODE_RESTART";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="NodeRestartException" /> class with a cancellation token.
    /// </summary>
    /// <param name="message">The error message.</param>
    /// <param name="cancellationToken">The cancellation token associated with the restart.</param>
    public NodeRestartException(string message, CancellationToken cancellationToken) : base(message)
    {
        CancellationToken = cancellationToken;
        ErrorCode = "NODE_RESTART";
    }

    /// <summary>
    ///     Gets the cancellation token associated with the node restart.
    /// </summary>
    public CancellationToken CancellationToken { get; }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when the maximum number of node restart attempts is exceeded.
///     See <see href="~/docs/reference/api/exceptions.md#maxnoderestartattemptsexceededexception" /> for detailed documentation.
/// </summary>
public sealed class MaxNodeRestartAttemptsExceededException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="MaxNodeRestartAttemptsExceededException" /> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public MaxNodeRestartAttemptsExceededException(string message) : base(message)
    {
        ErrorCode = "MAX_NODE_RESTART_ATTEMPTS_EXCEEDED";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="MaxNodeRestartAttemptsExceededException" /> class with a specified error message
    ///     and a reference to the inner exception that is the cause of this exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public MaxNodeRestartAttemptsExceededException(string message, Exception innerException) : base(message, innerException)
    {
        ErrorCode = "MAX_NODE_RESTART_ATTEMPTS_EXCEEDED";
    }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}

/// <summary>
///     Exception thrown when a branch handler fails during execution.
///     See <see href="~/docs/reference/api/exceptions.md#branchhandlerexception" /> for detailed documentation.
/// </summary>
/// <remarks>
///     <para>
///         This exception wraps errors that occur in user-provided branch handler delegates within a <c>BranchNode&lt;T&gt;</c>.
///         Branch handlers are executed in parallel, and by default a failure fails the item: the node's resilience
///         policy is asked what to do with it through <c>DecideItemFailureAsync</c>.
///     </para>
///     <para>
///         The exception provides context about which branch handler failed and which item was being processed,
///         allowing error handlers to make informed decisions about how to proceed.
///     </para>
/// </remarks>
/// <example>
///     <code>
/// // Dead-letter an item whose optional handler failed; follow the node's options for the others.
/// public class MyPolicy : ResiliencePolicyBase
/// {
///     public override ValueTask&lt;ResilienceDecision&gt; DecideItemFailureAsync&lt;TIn&gt;(
///         ItemFailure&lt;TIn&gt; failure,
///         CancellationToken cancellationToken)
///     {
///         if (failure.Exception is BranchHandlerException { BranchIndex: 1 })
///             return ValueTask.FromResult(ResilienceDecision.DeadLetter);
///
///         return base.DecideItemFailureAsync(failure, cancellationToken);
///     }
/// }
/// </code>
/// </example>
public sealed class BranchHandlerException : PipelineException
{
    /// <summary>
    ///     Initializes a new instance of the <see cref="BranchHandlerException" /> class.
    /// </summary>
    /// <param name="nodeId">The ID of the branch node where the handler failed.</param>
    /// <param name="branchIndex">The zero-based index of the branch handler that failed.</param>
    /// <param name="innerException">The exception that occurred in the branch handler.</param>
    public BranchHandlerException(string nodeId, int branchIndex, Exception innerException)
        : base($"Branch handler {branchIndex} failed in node '{nodeId}'.", innerException)
    {
        NodeId = nodeId;
        BranchIndex = branchIndex;
        FailedBranchIndexes = [branchIndex];
        ErrorCode = "BRANCH_HANDLER_FAILED";
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="BranchHandlerException" /> class with item context.
    /// </summary>
    /// <param name="nodeId">The ID of the branch node where the handler failed.</param>
    /// <param name="branchIndex">The zero-based index of the branch handler that failed.</param>
    /// <param name="failedItem">The item that was being processed when the failure occurred.</param>
    /// <param name="innerException">The exception that occurred in the branch handler.</param>
    public BranchHandlerException(string nodeId, int branchIndex, object? failedItem, Exception innerException)
        : base($"Branch handler {branchIndex} failed in node '{nodeId}'.", innerException)
    {
        NodeId = nodeId;
        BranchIndex = branchIndex;
        FailedBranchIndexes = [branchIndex];
        FailedItem = failedItem;
        ErrorCode = "BRANCH_HANDLER_FAILED";
    }

    /// <summary>
    ///     Gets the ID of the branch node where the handler failed.
    /// </summary>
    public string NodeId { get; }

    /// <summary>
    ///     Gets the zero-based index of the branch handler that failed.
    /// </summary>
    public int BranchIndex { get; }

    /// <summary>
    ///     Gets the zero-based index of every handler that failed for the item on this attempt, including
    ///     <see cref="BranchIndex" />. An item retry runs these handlers and no others.
    /// </summary>
    public IReadOnlyList<int> FailedBranchIndexes { get; internal set; }

    /// <summary>
    ///     Gets the item that was being processed when the failure occurred, if available.
    /// </summary>
    public object? FailedItem { get; }

    /// <summary>
    ///     Gets the error code associated with this exception.
    /// </summary>
    public string ErrorCode { get; }
}
