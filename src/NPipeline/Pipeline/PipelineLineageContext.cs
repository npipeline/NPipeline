using NPipeline.Execution.Lineage;
using NPipeline.Lineage;

namespace NPipeline.Pipeline;

/// <summary>
///     Lineage services and resolved sinks for a pipeline run.
/// </summary>
public sealed class PipelineLineageContext
{
    internal PipelineLineageContext(ILineageFactory lineageFactory)
    {
        LineageFactory = lineageFactory;
    }

    /// <summary>
    ///     The factory for creating lineage-related components.
    /// </summary>
    public ILineageFactory LineageFactory { get; }

    /// <summary>
    ///     The lineage module driving this run.
    /// </summary>
    /// <remarks>
    ///     Set by the runner from its own <see cref="ILineage" /> before the pipeline is built, so that build-time
    ///     lineage adapters and runtime lineage handling always come from the same instance. Defaults to
    ///     <see cref="NullLineage.Instance" /> for a context that is not being run by a runner.
    /// </remarks>
    public ILineage Module { get; internal set; } = NullLineage.Instance;

    /// <summary>
    ///     Item-level lineage sink resolved for the current run.
    /// </summary>
    public ILineageSink? LineageSink { get; internal set; }

    /// <summary>
    ///     The caller's decorator that <see cref="LineageSink" /> already has applied, if any. A sub-pipeline that
    ///     inherits the sink inherits this with it, so that its own run does not apply the same decorator again.
    /// </summary>
    internal Func<ILineageSink?, ILineageSink?>? AppliedSinkDecorator { get; set; }

    /// <summary>
    ///     Pipeline-level lineage sink resolved for the current run.
    /// </summary>
    public IPipelineLineageSink? PipelineLineageSink { get; internal set; }

    /// <summary>
    ///     Item-level lineage collector resolved for the current run.
    /// </summary>
    public ILineageCollector? LineageCollector { get; internal set; }

    /// <summary>
    ///     Per-node item lineage state for the run.
    /// </summary>
    internal LineageNodeOutcomeRegistry Outcomes { get; } = new();
}
