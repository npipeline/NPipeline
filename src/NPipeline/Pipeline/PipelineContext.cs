using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.ExceptionServices;
using NPipeline.Configuration;
using NPipeline.ErrorHandling;
using NPipeline.Lineage;
using NPipeline.Observability;
using NPipeline.Observability.Logging;
using NPipeline.Observability.Tracing;
using NPipeline.Reliability;
using NPipeline.State;

namespace NPipeline.Pipeline;

/// <summary>
///     Provides a context for a single pipeline run, allowing for the passing of runtime configuration and state.
/// </summary>
/// <remarks>
///     <para>
///         <strong>One Run Per Context:</strong>
///         A context holds the state of one run: its identity, node outcomes, resolved sinks, and the resources to
///         dispose. Create a new context for each run. Running a pipeline with a context that has already been used
///         throws an <see cref="InvalidOperationException" />, whether the earlier run succeeded, failed, or is still in
///         progress.
///     </para>
///     <para>
///         <strong>Optimization Profile Controls Thread Safety:</strong>
///     </para>
///     <para>
///         <see cref="PipelineContext" /> chooses dictionary implementations by
///         <see cref="PipelineContextConfiguration.OptimizationProfile" />:
///         <list type="bullet">
///             <item>
///                 <description>
///                     <see cref="PipelineOptimizationProfile.Default" /> uses
///                     <see cref="ConcurrentDictionary{TKey,TValue}" /> for <see cref="Parameters" />,
///                     <see cref="Items" />, and <see cref="Properties" />. A caller-supplied dictionary that is not
///                     already concurrent is copied for <see cref="Parameters" /> and wrapped in a synchronized
///                     wrapper for <see cref="Items" /> and <see cref="Properties" />, so the caller still observes
///                     its entries.
///                 </description>
///             </item>
///             <item>
///                 <description>
///                     <see cref="PipelineOptimizationProfile.HighThroughput" /> uses pooled
///                     <see cref="Dictionary{TKey,TValue}" /> instances for minimum overhead.
///                 </description>
///             </item>
///         </list>
///     </para>
///     <para>
///         <strong>Single-Pipeline Execution (Default):</strong>
///         All operations are inherently single-threaded. No synchronization needed.
///     </para>
///     <para>
///         <strong>Parallel Node Execution:</strong>
///         When using parallel execution strategies (e.g. ParallelExecutionStrategy),
///         each worker thread processes independent data items through the pipeline. Context dictionaries remain profile-dependent:
///         concurrent-safe in <see cref="PipelineOptimizationProfile.Default" />, and not thread-safe in
///         <see cref="PipelineOptimizationProfile.HighThroughput" />. State updates during parallel execution should use:
///         <list type="bullet">
///             <item>
///                 <description>
///                     <see cref="IPipelineStateManager" /> for thread-safe, node-aware state management
///                 </description>
///             </item>
///             <item>
///                 <description>Node-level synchronization within custom node implementations</description>
///             </item>
///         </list>
///     </para>
///     <para>
///         <strong>Why Not ConcurrentDictionary?</strong>
///         Thread-safe dictionaries add overhead (locks, memory barriers, allocations). NPipeline follows
///         "pay for what you use" by using concurrent dictionaries in <see cref="PipelineOptimizationProfile.Default" />
///         and pooled dictionaries in <see cref="PipelineOptimizationProfile.HighThroughput" />.
///     </para>
///     <para>
///         <strong>Composition Model:</strong>
///         <see cref="PipelineContext" /> composes focused context objects (<see cref="RunIdentity" />, <see cref="ExecutionConfiguration" />,
///         <see cref="Observability" />, <see cref="NodeEnvironment" />, and <see cref="Lineage" />) and exposes compatibility properties
///         for existing node and extension code.
///     </para>
/// </remarks>
public sealed class PipelineContext : IAsyncDisposable
{
    // Composite disposal registry for lifecycle-managed IAsyncDisposable resources (lazy initialized).
    // Guarded by _disposalGate: terminal nodes below a fan-out drain concurrently and may each register a resource.
    // Typical pipeline runs put a handful of entries in each context dictionary.
    private const int DefaultContextDictionaryCapacity = 10;

    // The token the context was created with, and the token linked to the runner's token for the run in progress.
    private readonly CancellationToken _configuredCancellationToken;

    private readonly object _disposalGate = new();
    private readonly bool _ownsItemsDictionary;
    private readonly bool _ownsParametersDictionary;
    private readonly bool _ownsPropertiesDictionary;
    private List<IAsyncDisposable>? _disposables;
    private volatile bool _disposed;

    // Background disposals started for resources registered after disposal completed. Tracked rather than
    // fire-and-forget so a subsequent DisposeAsync can await them instead of leaving unobserved work behind.
    private List<Task>? _lateDisposals;
    private volatile RunCancellation? _runCancellation;

    // Null unless a run is in progress and its nodes haven't all finished. Guarded by _disposalGate.
    private List<Func<CancellationToken, ValueTask>>? _runSuccessActions;
    private int _used;

    /// <summary>
    ///     Creates a new <see cref="PipelineContext" /> with the specified configuration.
    ///     All unspecified components use sensible defaults.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         <strong>Optimization Profile:</strong>
    ///     </para>
    ///     <para>
    ///         When the <see cref="PipelineContextConfiguration.OptimizationProfile" /> is
    ///         <see cref="PipelineOptimizationProfile.Default" />, the <see cref="Parameters" />,
    ///         <see cref="Items" />, and <see cref="Properties" /> dictionaries are backed by
    ///         <see cref="ConcurrentDictionary{TKey,TValue}" /> to prevent race conditions when
    ///         scaling to parallel execution. When <see cref="PipelineOptimizationProfile.HighThroughput" />,
    ///         ordinary <see cref="Dictionary{TKey,TValue}" /> instances are used for zero locking overhead.
    ///     </para>
    ///     <para>
    ///         <strong>Thread Safety:</strong>
    ///     </para>
    ///     <para>
    ///         When using <see cref="PipelineOptimizationProfile.Default" />, the dictionaries support
    ///         concurrent reads and writes. When using <see cref="PipelineOptimizationProfile.HighThroughput" />,
    ///         they are NOT thread-safe. In both cases, <see cref="IPipelineStateManager" /> is recommended
    ///         for complex shared state in parallel execution scenarios.
    ///     </para>
    /// </remarks>
    /// <example>
    ///     <code>
    ///         // Simple - all defaults
    ///         var context = new PipelineContext();
    /// 
    ///         // With configuration (cancellation token)
    ///         var context = new PipelineContext(
    ///             PipelineContextConfiguration.WithCancellation(cancellationToken));
    /// 
    ///         // With complex configuration
    ///         var config = new PipelineContextConfiguration(
    ///             CancellationToken: cancellationToken,
    ///             Parameters: parameters);
    ///         var context = new PipelineContext(config);
    ///     </code>
    /// </example>
    public PipelineContext(PipelineContextConfiguration? config = null)
    {
        config ??= PipelineContextConfiguration.Default;
        var profileBehavior = OptimizationProfileBehaviorRegistry.For(config.OptimizationProfile);

        if (config.Parameters is not null && profileBehavior.UsesThreadSafeContextDictionaries)
        {
            // Parameters are inputs, so nothing depends on getting the caller's instance back. Copying them into an
            // owned concurrent dictionary keeps the documented thread-safety guarantee.
            Parameters = new ConcurrentDictionary<string, object>(config.Parameters);
            _ownsParametersDictionary = true;
        }
        else if (config.Parameters is not null)
        {
            Parameters = config.Parameters;
        }
        else
        {
            Parameters = CreateOwnedDictionary(profileBehavior);
            _ownsParametersDictionary = true;
        }

        // Items and Properties are the caller's bags: existing behaviour expects entries written through the context to
        // be visible on the supplied instance. A non-concurrent instance is wrapped so those writes stay safe under the
        // Default profile, while the caller keeps observing them.
        if (config.Items is not null)
            Items = WrapIfNeeded(config.Items, profileBehavior);
        else
        {
            Items = CreateOwnedDictionary(profileBehavior);
            _ownsItemsDictionary = true;
        }

        if (config.Properties is not null)
            Properties = WrapIfNeeded(config.Properties, profileBehavior);
        else
        {
            Properties = CreateOwnedDictionary(profileBehavior);
            _ownsPropertiesDictionary = true;
        }

        var loggerFactory = config.LoggerFactory ?? NullLoggerFactory.Instance;
        var tracer = config.Tracer ?? NullPipelineTracer.Instance;
        var observabilityFactory = config.ObservabilityFactory ?? new DefaultObservabilityFactory();
        var lineageFactory = config.LineageFactory ?? new DefaultLineageFactory(loggerFactory);

        _configuredCancellationToken = config.CancellationToken;
        DeadLetterSink = config.DeadLetterSink;
        ErrorHandlerFactory = config.ErrorHandlerFactory ?? new DefaultErrorHandlerFactory();

        RunIdentity = new PipelineRunIdentityContext(DateTime.UtcNow)
        {
            RunId = config.RunId,
            PipelineName = string.IsNullOrWhiteSpace(config.PipelineName) ? null : config.PipelineName,
        };
        ExecutionConfiguration = new PipelineExecutionConfigurationContext(config.OptimizationProfile);
        ConfiguredResiliencePolicy = config.ResiliencePolicy;

        if (config.ResiliencePolicy is not null)
            ExecutionConfiguration.ResiliencePolicy = config.ResiliencePolicy;

        Observability = new PipelineObservabilityContext(loggerFactory, tracer, observabilityFactory);
        NodeEnvironment = new PipelineNodeEnvironmentContext();
        Lineage = new PipelineLineageContext(lineageFactory);
    }

    /// <summary>
    ///     Focused run identity state for this execution.
    /// </summary>
    public PipelineRunIdentityContext RunIdentity { get; }

    /// <summary>
    ///     Focused execution configuration and resilience state for this execution.
    /// </summary>
    public PipelineExecutionConfigurationContext ExecutionConfiguration { get; }

    /// <summary>
    ///     Focused observability surface for this execution.
    /// </summary>
    public PipelineObservabilityContext Observability { get; }

    /// <summary>
    ///     Focused node environment state for this execution.
    /// </summary>
    public PipelineNodeEnvironmentContext NodeEnvironment { get; }

    /// <summary>
    ///     Focused lineage services and sink state for this execution.
    /// </summary>
    public PipelineLineageContext Lineage { get; }

    /// <summary>
    ///     A dictionary to hold any runtime parameters for the pipeline.
    /// </summary>
    /// <remarks>
    ///     <strong>Thread Safety:</strong> Thread-safe in <see cref="PipelineOptimizationProfile.Default" /> mode
    ///     (backed by <see cref="ConcurrentDictionary{TKey,TValue}" />). Not thread-safe in
    ///     <see cref="PipelineOptimizationProfile.HighThroughput" /> mode.
    /// </remarks>
    public IDictionary<string, object> Parameters { get; }

    /// <summary>
    ///     A dictionary for sharing state between pipeline nodes.
    /// </summary>
    /// <remarks>
    ///     <strong>Thread Safety:</strong> Thread-safe in <see cref="PipelineOptimizationProfile.Default" /> mode
    ///     (backed by <see cref="ConcurrentDictionary{TKey,TValue}" />). Not thread-safe in
    ///     <see cref="PipelineOptimizationProfile.HighThroughput" /> mode.
    ///     <para>
    ///         In parallel execution scenarios, if multiple worker threads need to share state, consider:
    ///         <list type="bullet">
    ///             <item>
    ///                 <description>Using <see cref="IPipelineStateManager" /> from <see cref="StateManager" /></description>
    ///             </item>
    ///             <item>
    ///                 <description>Implementing node-level synchronization in custom transforms</description>
    ///             </item>
    ///             <item>
    ///                 <description>Using atomic operations for simple counters (with <see cref="System.Threading.Interlocked" />)</description>
    ///             </item>
    ///         </list>
    ///     </para>
    /// </remarks>
    public IDictionary<string, object> Items { get; }

    /// <summary>
    ///     A dictionary for storing properties that can be used by extensions and plugins.
    ///     This provides a way to extend the PipelineContext without modifying its core structure.
    /// </summary>
    /// <remarks>
    ///     Thread-safe in <see cref="PipelineOptimizationProfile.Default" /> mode
    ///     (backed by <see cref="ConcurrentDictionary{TKey,TValue}" />). Common uses include:
    ///     <para>
    ///         This bag is yours: the framework keeps its own state on the typed members of this context and its
    ///         sub-contexts, and never reads or writes a key here.
    ///     </para>
    /// </remarks>
    public IDictionary<string, object> Properties { get; }

    /// <summary>
    ///     A cancellation token to monitor for pipeline cancellation requests.
    /// </summary>
    /// <remarks>
    ///     While a run is in progress this token is cancelled when the token this context was created with is cancelled,
    ///     when the token passed to
    ///     <see cref="IPipelineRunner.RunAsync(IPipelineDefinition, PipelineContext, CancellationToken)" /> is
    ///     cancelled, or when the runner cancels the run itself to stop sibling nodes after one of them failed. Outside
    ///     a run it is the token the context was created with.
    /// </remarks>
    public CancellationToken CancellationToken => _runCancellation?.Token ?? _configuredCancellationToken;

    /// <summary>
    ///     The resilience policy supplied through <see cref="PipelineContextConfiguration" />, if any.
    /// </summary>
    /// <remarks>
    ///     Kept separately from <see cref="PipelineExecutionConfigurationContext.ResiliencePolicy" />, which the setup
    ///     stage overwrites with the graph's policy. Precedence at run time is graph instance, then graph type, then
    ///     this, then <see cref="DefaultResiliencePolicy.Instance" />.
    /// </remarks>
    internal IResiliencePolicy? ConfiguredResiliencePolicy { get; }

    /// <summary>
    ///     Wraps whichever resilience policy the run resolves, at every level: a node's own policy, the graph's, the
    ///     context's, or the default. Used by the testing harness to observe failures without replacing the pipeline's
    ///     own policy, which still runs inside the wrapper.
    /// </summary>
    /// <remarks>
    ///     Applied when the run's policy is bound and when a node's own policy is applied, never per item.
    /// </remarks>
    internal Func<IResiliencePolicy, IResiliencePolicy>? ResiliencePolicyOverride { get; set; }

    /// <summary>
    ///     Returns <paramref name="policy" /> wrapped by the <see cref="PipelineContextKeys.ResiliencePolicyDecorator" /> in
    ///     <see cref="Properties" />, then by <see cref="ResiliencePolicyOverride" />, when they are set.
    /// </summary>
    /// <param name="nodeId">The node whose own policy this is, or null for the run's policy.</param>
    /// <param name="policy">The resolved policy.</param>
    internal IResiliencePolicy ApplyResiliencePolicyOverride(string? nodeId, IResiliencePolicy policy)
    {
        if (Properties.TryGetValue(PipelineContextKeys.ResiliencePolicyDecorator, out var decoratorObj) &&
            decoratorObj is Func<string?, IResiliencePolicy, IResiliencePolicy> decorator)
            policy = decorator(nodeId, policy);

        return ResiliencePolicyOverride is { } wrap ? wrap(policy) : policy;
    }

    /// <summary>
    ///     The sink for items that have failed processing and have been redirected.
    /// </summary>
    public IDeadLetterSink? DeadLetterSink { get; internal set; }

    /// <summary>
    ///     The sink a run bound to <see cref="DeadLetterSink" />, with the caller's decorator already applied. A
    ///     sub-pipeline inherits it, so that its own run does not decorate the same sink again.
    /// </summary>
    internal IDeadLetterSink? BoundDeadLetterSink { get; set; }

    /// <summary>
    ///     The factory for creating dead-letter sinks.
    /// </summary>
    public IErrorHandlerFactory ErrorHandlerFactory { get; }

    /// <summary>
    ///     The state manager for this pipeline run, if any.
    /// </summary>
    /// <remarks>
    ///     Set it here, or supply one for every run of a pipeline with the
    ///     <c>ExecutionAnnotationKeys.GlobalStateManager</c> builder annotation, which setup applies to this property.
    /// </remarks>
    public IPipelineStateManager? StateManager { get; set; }

    /// <summary>
    ///     The stateful registry for this pipeline run, if any.
    /// </summary>
    /// <remarks>
    ///     Set it here, or supply one for every run of a pipeline with the
    ///     <c>ExecutionAnnotationKeys.GlobalStatefulRegistry</c> builder annotation, which setup applies to this
    ///     property.
    /// </remarks>
    public IStatefulRegistry? StatefulRegistry { get; set; }

    /// <summary>
    ///     Disposes all registered async disposables. Safe to call multiple times.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        List<IAsyncDisposable>? disposables;
        bool alreadyDisposed;

        lock (_disposalGate)
        {
            alreadyDisposed = _disposed;
            _disposed = true;
            disposables = _disposables;
            _disposables = null;
        }

        if (alreadyDisposed)
        {
            // Await anything a late registration started, so a caller who disposes again has a way to observe that
            // work rather than leaving it running unwatched.
            await DrainLateDisposalsAsync().ConfigureAwait(false);
            return;
        }

        List<Exception>? errors = null;

        if (disposables is not null)
        {
            // Dispose in reverse registration order: decorators are registered after the streams they wrap, so
            // LIFO tears the outer layer down before the inner one it depends on.
            for (var i = disposables.Count - 1; i >= 0; i--)
            {
                try
                {
                    await disposables[i].DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    errors ??= new List<Exception>();
                    errors.Add(ex);
                }
            }

            disposables.Clear();
        }

        ClearOwnedDictionaries();

        if (errors is { Count: > 0 })
            throw new AggregateException("One or more errors occurred disposing pipeline context resources.", errors);
    }

    /// <summary>
    ///     Claims this context for a run, and makes <see cref="CancellationToken" /> also observe
    ///     <paramref name="runCancellationToken" /> until the returned scope is disposed at the end of the run.
    /// </summary>
    /// <remarks>
    ///     Node execution observes the context's token. Without this link, cancelling the token passed to the runner
    ///     would reach only the setup stage and never stop a running pipeline.
    /// </remarks>
    /// <exception cref="InvalidOperationException">The context has already been used for a run.</exception>
    internal IDisposable BeginRun(CancellationToken runCancellationToken)
    {
        if (Interlocked.Exchange(ref _used, 1) != 0)
            throw new InvalidOperationException(ErrorMessages.ContextAlreadyUsed());

        // Always link, even when the caller's token cannot be cancelled: the runner needs to be able to cancel the
        // run itself, for example to stop sibling terminals when one fails.
        var linked = runCancellationToken.CanBeCanceled && runCancellationToken != _configuredCancellationToken
            ? CancellationTokenSource.CreateLinkedTokenSource(_configuredCancellationToken, runCancellationToken)
            : CancellationTokenSource.CreateLinkedTokenSource(_configuredCancellationToken);

        var runCancellation = new RunCancellation(this, linked);
        _runCancellation = runCancellation;

        lock (_disposalGate)
        {
            _runSuccessActions = [];
        }

        return runCancellation;
    }

    /// <summary>
    ///     Runs the actions registered with <see cref="TryRegisterForRunSuccess" />, in registration order. Each one runs even
    ///     if an earlier one failed, because they're independent: one source's checkpoint doesn't depend on another's.
    /// </summary>
    internal async Task RunSuccessActionsAsync()
    {
        List<Exception>? errors = null;

        foreach (var action in TakeRunSuccessActions())
        {
            try
            {
                await action(CancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                (errors ??= []).Add(ex);
            }
        }

        if (errors is { Count: 1 })
            ExceptionDispatchInfo.Capture(errors[0]).Throw();

        if (errors is not null)
            throw new AggregateException("Several actions registered for the run's success failed.", errors);
    }

    private List<Func<CancellationToken, ValueTask>> TakeRunSuccessActions()
    {
        lock (_disposalGate)
        {
            var actions = _runSuccessActions;
            _runSuccessActions = null;
            return actions ?? [];
        }
    }

    /// <summary>
    ///     Cancels the run in progress: every node observing <see cref="CancellationToken" /> is asked to stop, and the
    ///     run ends with <see cref="OperationCanceledException" />.
    /// </summary>
    /// <remarks>
    ///     <para>
    ///         Use it to stop a run you did not start, for example from a dashboard or a hosted service that only holds
    ///         the context. Cancelling a token linked from <see cref="CancellationToken" /> cannot reach the run.
    ///     </para>
    ///     <para>
    ///         Does nothing when no run is in progress, or when the run has already ended. A callback registered on the
    ///         run's token that throws is logged, not rethrown. The runner also calls this to stop sibling nodes that
    ///         are still draining after one of them failed.
    ///     </para>
    /// </remarks>
    public void RequestCancellation()
    {
        try
        {
            _runCancellation?.Cancel();
        }
        catch (ObjectDisposedException)
        {
            // The run already ended; there is nothing left to cancel.
        }
        catch (AggregateException ex)
        {
            // A user callback registered on the run's token threw. It must not replace the failure that caused the
            // cancellation, nor fail the caller that asked for it.
            try
            {
                PipelineRunnerLogMessages.CancellationCallbackFailed(Observability.LoggerFactory.CreateLogger("PipelineContext"), ex);
            }
            catch
            {
                // A failing logger has nowhere to report to.
            }
        }
    }

    private static IDictionary<string, object> CreateOwnedDictionary(IOptimizationProfileBehavior profileBehavior) =>
        profileBehavior.UsesThreadSafeContextDictionaries
            ? new ConcurrentDictionary<string, object>()
            : new Dictionary<string, object>(DefaultContextDictionaryCapacity);

    /// <summary>
    ///     Wraps a caller-supplied dictionary in a <see cref="SynchronizedDictionary" /> when the profile promises
    ///     thread safety and the instance does not already provide it. The caller keeps observing writes either way.
    /// </summary>
    private static IDictionary<string, object> WrapIfNeeded(
        IDictionary<string, object> supplied,
        IOptimizationProfileBehavior profileBehavior) =>
        profileBehavior.UsesThreadSafeContextDictionaries && supplied is not (ConcurrentDictionary<string, object> or SynchronizedDictionary)
            ? new SynchronizedDictionary(supplied)
            : supplied;

    /// <summary>
    ///     Creates a new pipeline context with all default values.
    /// </summary>
    /// <remarks>
    ///     A method, not a property: every call allocates a fresh context. As a property it read like a shared
    ///     singleton, and callers that mutated what they got back were relying on each access being new.
    /// </remarks>
    public static PipelineContext CreateDefault() => new(PipelineContextConfiguration.Default);

    /// <summary>
    ///     Registers an <see cref="IAsyncDisposable" /> resource to be disposed when the pipeline context is disposed.
    /// </summary>
    public void RegisterForDisposal(IAsyncDisposable disposable)
    {
        ArgumentNullException.ThrowIfNull(disposable);

        lock (_disposalGate)
        {
            // Re-check under the gate: disposal may have started between the fast check above and here.
            if (!_disposed)
            {
                // Lazy initialize the disposables list only when needed
                _disposables ??= new List<IAsyncDisposable>(8);
                _disposables.Add(disposable);
                return;
            }
        }

        DisposeLateRegistration(disposable);
    }

    /// <summary>
    ///     Registers an action to run once the run has succeeded: every node has finished, so every sink has consumed its whole
    ///     input. Use it for work that a failed run must not do, such as saving how far a source has read.
    /// </summary>
    /// <param name="action">
    ///     The action. It runs before the run's nodes are disposed, and its token is the run's. If it throws, the run fails.
    /// </param>
    /// <returns>
    ///     <c>true</c> if the action is registered. <c>false</c> if no run is in progress, such as in a unit test that opens a
    ///     node directly, or if the run's nodes have already finished. The action then never runs.
    /// </returns>
    /// <remarks>
    ///     When the run fails or is cancelled, the action is dropped. A sub-pipeline is a run of its own, so an action that is
    ///     registered on its context runs when the sub-pipeline succeeds.
    /// </remarks>
    public bool TryRegisterForRunSuccess(Func<CancellationToken, ValueTask> action)
    {
        ArgumentNullException.ThrowIfNull(action);

        lock (_disposalGate)
        {
            _runSuccessActions?.Add(action);
            return _runSuccessActions is not null;
        }
    }

    private void DisposeLateRegistration(IAsyncDisposable disposable)
    {
        // Registered after disposal completed: dispose immediately to avoid leaking the resource. Most stream
        // disposals complete synchronously, so try that first and avoid scheduling any background work at all.
        ValueTask disposal;

        try
        {
            disposal = disposable.DisposeAsync();
        }
        catch (Exception ex)
        {
            LogLateRegistrationFailure(ex);
            return;
        }

        if (disposal.IsCompletedSuccessfully)
            return;

        var pending = AwaitLateDisposalAsync(disposal);

        if (pending.IsCompleted)
            return;

        lock (_disposalGate)
        {
            _lateDisposals ??= new List<Task>(1);
            _lateDisposals.Add(pending);
        }
    }

    private async Task AwaitLateDisposalAsync(ValueTask disposal)
    {
        try
        {
            await disposal.ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            // Log but don't propagate - we're already past disposal.
            LogLateRegistrationFailure(ex);
        }
    }

    private void LogLateRegistrationFailure(Exception ex)
    {
        var logger = Observability.LoggerFactory.CreateLogger("PipelineContext");
        PipelineContextLogMessages.LateRegistrationDisposalFailed(logger, ex.Message);
    }

    private async ValueTask DrainLateDisposalsAsync()
    {
        List<Task>? pending;

        lock (_disposalGate)
        {
            pending = _lateDisposals;
            _lateDisposals = null;
        }

        if (pending is not null)
            await Task.WhenAll(pending).ConfigureAwait(false);
    }

    /// <summary>
    ///     Attempts to get the stateful registry for this pipeline run.
    /// </summary>
    /// <param name="registry">The stateful registry if available.</param>
    /// <returns>True if a stateful registry is available, false otherwise.</returns>
    public bool TryGetStatefulRegistry([NotNullWhen(true)] out IStatefulRegistry? registry)
    {
        registry = StatefulRegistry;
        return registry is not null;
    }

    private void ClearOwnedDictionaries()
    {
        ExecutionConfiguration.ResetResilienceOptions();
        NodeEnvironment.NodeExecutionScopeRegistry.Clear();

        if (_ownsParametersDictionary)
            Parameters.Clear();

        if (_ownsItemsDictionary)
            Items.Clear();

        if (_ownsPropertiesDictionary)
            Properties.Clear();
    }

    /// <summary>
    ///     The linked token for one run. The token is captured up front so that code still reading it after the run has
    ///     ended gets a valid token rather than an <see cref="ObjectDisposedException" />.
    /// </summary>
    private sealed class RunCancellation(PipelineContext owner, CancellationTokenSource source) : IDisposable
    {
        public CancellationToken Token { get; } = source.Token;

        public void Cancel() => source.Cancel();

        public void Dispose()
        {
            // Unlink first, so readers fall back to the context's own token before the linked source is disposed.
            owner._runCancellation = null;
            _ = owner.TakeRunSuccessActions();
            source.Dispose();
        }
    }
}
