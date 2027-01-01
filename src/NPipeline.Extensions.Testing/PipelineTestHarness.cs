using System.Diagnostics;
using NPipeline.Execution;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Extensions.Testing;

/// <summary>
///     A fluent test harness for pipeline execution with assertion helpers.
/// </summary>
/// <typeparam name="TPipeline">The type of the pipeline definition to test.</typeparam>
/// <remarks>
///     <para>
///         PipelineTestHarness simplifies testing pipelines by providing:
///         - Fluent configuration methods
///         - Automatic error capturing for assertions
///         - Execution timing and metrics
///         - Direct access to pipeline context and results
///     </para>
///     <para>
///         Example usage:
///         <code>
/// var result = await new PipelineTestHarness&lt;MyPipeline&gt;()
///     .WithParameter("input", testData)
///     .CaptureErrors()
///     .RunAsync();
/// 
/// result.Success.Should().BeTrue();
/// result.Duration.Should().BeLessThan(TimeSpan.FromSeconds(1));
/// result.Errors.Should().BeEmpty();
/// </code>
///     </para>
/// </remarks>
public sealed class PipelineTestHarness<TPipeline> where TPipeline : IPipelineDefinition, new()
{
    private readonly CapturedErrorList _capturedErrors = new();
    private readonly IPipelineRunner _pipelineRunner;
    private bool _captureErrors;
    private ResilienceDecision _errorHandlingDecision = ResilienceDecision.Skip;

    /// <summary>
    ///     Creates a new test harness for the specified pipeline definition.
    /// </summary>
    /// <param name="context">The pipeline context to use. Defaults to a new context if not provided.</param>
    /// <param name="pipelineRunner">The pipeline runner to use. Defaults to a new <see cref="PipelineRunner" /> if not provided.</param>
    public PipelineTestHarness(PipelineContext? context = null, IPipelineRunner? pipelineRunner = null)
    {
        Context = context ?? new PipelineContext();
        _pipelineRunner = pipelineRunner ?? PipelineRunner.Create();
    }

    /// <summary>
    ///     Gets the pipeline context being used by this harness.
    /// </summary>
    public PipelineContext Context { get; }

    /// <summary>
    ///     Gets the list of errors that have been captured so far.
    /// </summary>
    /// <remarks>
    ///     The list grows as the run captures errors, and is safe to read while the run is in progress.
    /// </remarks>
    public IReadOnlyList<Exception> CapturedErrors => _capturedErrors;

    /// <summary>
    ///     Adds or updates a parameter in the pipeline context.
    /// </summary>
    /// <param name="key">The parameter key.</param>
    /// <param name="value">The parameter value.</param>
    /// <returns>This harness for fluent chaining.</returns>
    public PipelineTestHarness<TPipeline> WithParameter(string key, object value)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        Context.Parameters[key] = value;
        return this;
    }

    /// <summary>
    ///     Adds multiple parameters to the pipeline context.
    /// </summary>
    /// <param name="parameters">A dictionary of parameters to add.</param>
    /// <returns>This harness for fluent chaining.</returns>
    public PipelineTestHarness<TPipeline> WithParameters(IDictionary<string, object> parameters)
    {
        ArgumentNullException.ThrowIfNull(parameters);

        foreach (var kvp in parameters)
        {
            Context.Parameters[kvp.Key] = kvp.Value;
        }

        return this;
    }

    /// <summary>
    ///     Adds an item to the pipeline context's Items dictionary.
    /// </summary>
    /// <param name="key">The item key.</param>
    /// <param name="value">The item value.</param>
    /// <returns>This harness for fluent chaining.</returns>
    public PipelineTestHarness<TPipeline> WithContextItem(string key, object value)
    {
        ArgumentNullException.ThrowIfNull(key);
        ArgumentNullException.ThrowIfNull(value);
        Context.Items[key] = value;
        return this;
    }

    /// <summary>
    ///     Sets the execution observer for the pipeline.
    /// </summary>
    /// <param name="observer">The observer to use.</param>
    /// <returns>This harness for fluent chaining.</returns>
    public PipelineTestHarness<TPipeline> WithExecutionObserver(IExecutionObserver observer)
    {
        Context.Observability.ExecutionObserver = observer;
        return this;
    }

    /// <summary>
    ///     Configures the harness to capture errors that occur during execution instead of throwing them.
    ///     Captured errors will be available in <see cref="PipelineExecutionResult.Errors" />.
    /// </summary>
    /// <param name="decision">The resilience decision to apply when errors are captured. Defaults to <see cref="ResilienceDecision.Skip" />.</param>
    /// <returns>This harness for fluent chaining.</returns>
    public PipelineTestHarness<TPipeline> CaptureErrors(ResilienceDecision decision = ResilienceDecision.Skip)
    {
        _captureErrors = true;
        _errorHandlingDecision = decision;
        return this;
    }

    /// <summary>
    ///     Runs the pipeline and returns the execution result.
    /// </summary>
    /// <param name="cancellationToken">A cancellation token to observe, in addition to the context's own token.</param>
    /// <returns>A result object containing success status, duration, errors, and the execution context.</returns>
    /// <remarks>
    ///     Create a new harness for each run. The run uses <see cref="Context" /> itself, which is good for only one run,
    ///     so a second call reports a failure (NP0429).
    /// </remarks>
    public async Task<PipelineExecutionResult> RunAsync(CancellationToken cancellationToken = default)
    {
        // A second call is refused, and its result should report only that.
        _capturedErrors.Clear();

        // Wrap whichever policy the run resolves (a node's own, the pipeline's, or the context's), so errors are
        // captured even when the pipeline registers its own policy, and that policy still runs first.
        if (_captureErrors)
            Context.ResiliencePolicyOverride = policy => new CapturingResiliencePolicy(policy, _capturedErrors, _errorHandlingDecision);

        var stopwatch = Stopwatch.StartNew();
        var success = true;
        List<Exception> uncaughtErrors = [];

        try
        {
            await _pipelineRunner.RunAsync(new TPipeline(), Context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            success = false;
            uncaughtErrors.Add(ex);
        }
        finally
        {
            stopwatch.Stop();
        }

        // Combine any captured errors with uncaught exceptions
        List<Exception> allErrors =
        [
            .. _capturedErrors.ToArray(),
            .. uncaughtErrors,
        ];

        return new PipelineExecutionResult(success, stopwatch.Elapsed, allErrors, Context);
    }
}
