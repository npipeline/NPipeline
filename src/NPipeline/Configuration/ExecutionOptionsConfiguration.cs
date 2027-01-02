using NPipeline.Execution;
using NPipeline.State;
using NPipeline.Visualization;

namespace NPipeline.Configuration;

/// <summary>
///     Configuration for execution options.
/// </summary>
public sealed record ExecutionOptionsConfiguration
{
    /// <summary>
    ///     The options set for individual nodes, and the pipeline's defaults for them.
    /// </summary>
    public NodeOptionsCollection NodeOptions { get; init; } = NodeOptionsCollection.Empty;

    /// <summary>
    ///     The observer given to every run of the pipeline. Null keeps the run context's own.
    /// </summary>
    public IExecutionObserver? ExecutionObserver { get; init; }

    /// <summary>
    ///     The state manager given to every run of the pipeline. Null keeps the run context's own.
    /// </summary>
    public IPipelineStateManager? StateManager { get; init; }

    /// <summary>
    ///     The stateful registry given to every run of the pipeline. Null keeps the run context's own.
    /// </summary>
    public IStatefulRegistry? StatefulRegistry { get; init; }

    /// <summary>
    ///     What each node receives and returns in this run, keyed by node id. Null until the run's runtime binder sets it.
    /// </summary>
    public IReadOnlyDictionary<string, RuntimeNodeStreamContract>? StreamContracts { get; init; }

    /// <summary>
    ///     The optional visualizer.
    /// </summary>
    public IPipelineVisualizer? Visualizer { get; init; }

    /// <summary>
    ///     Creates a new ExecutionOptionsConfiguration with default values.
    /// </summary>
    public static ExecutionOptionsConfiguration Default => new();
}
