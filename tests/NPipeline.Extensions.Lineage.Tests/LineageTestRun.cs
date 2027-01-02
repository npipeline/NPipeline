using System.Collections.Concurrent;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Lineage.Tests;

/// <summary>
///     Runs a pipeline defined in a test, and keeps what reached its sinks and every lineage record it wrote.
/// </summary>
internal sealed class LineageTestRun
{
    private const string Key = "test.lineage.run";

    private readonly ConcurrentQueue<DeadLetterEnvelope> _deadLetters = new();
    private readonly ConcurrentQueue<object?> _delivered = new();
    private readonly ConcurrentQueue<LineageRecord> _records = new();

    public static LineageOptions Everything { get; } = LineageOptions.CompleteLineage with { CaptureHopSnapshots = false };

    public IReadOnlyList<LineageRecord> Records => [.. _records];

    public IReadOnlyList<object?> Delivered => [.. _delivered];

    public IReadOnlyList<DeadLetterEnvelope> DeadLetters => [.. _deadLetters];

    public IReadOnlyList<LineageRecord> FinalRecords => [.. _records.Where(static r => r.IsTerminal)];

    public IReadOnlyList<LineageRecord> At(string nodeId) => [.. _records.Where(r => r.NodeId == nodeId)];

    /// <summary>
    ///     Runs the pipeline <paramref name="define" /> builds, with item-level lineage when there are
    ///     <paramref name="options" />. Fails rather than hangs when the run does not finish.
    /// </summary>
    public static async Task<LineageTestRun> RunAsync(Action<PipelineBuilder> define, LineageOptions? options)
    {
        var run = new LineageTestRun();
        await using var context = new PipelineContext();

        context.Items[Key] = (Action<PipelineBuilder>)(builder =>
        {
            if (options is not null)
            {
                builder.EnableItemLevelLineage(_ => options);
                builder.AddLineageSink(new RecordingLineageSink(run._records));
            }

            builder.AddDeadLetterSink(new RecordingDeadLetterSink(run._deadLetters));
            define(builder);
        });

        context.Items[typeof(LineageTestRun).FullName!] = run;
        await new PipelineRunnerBuilder().UseLineage().Build().RunAsync<DelegatedPipeline>(context).WaitAsync(TimeSpan.FromSeconds(20));
        return run;
    }

    public static SourceNodeHandle<T> AddItems<T>(PipelineBuilder builder, IReadOnlyList<T> items, string name) =>
        builder.AddSource(() => items, name);

    public static SinkNodeHandle<T> AddRecordingSink<T>(PipelineBuilder builder, string name) => builder.AddSink<RecordingSink<T>, T>(name);

    private sealed class DelegatedPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) => ((Action<PipelineBuilder>)context.Items[Key]!)(builder);
    }

    private sealed class RecordingSink<T> : SinkNode<T>
    {
        public override async Task ConsumeAsync(IDataStream<T> input, PipelineContext context, CancellationToken cancellationToken)
        {
            var run = (LineageTestRun)context.Items[typeof(LineageTestRun).FullName!]!;

            await foreach (var item in input.WithCancellation(cancellationToken))
                run._delivered.Enqueue(item);
        }
    }

    private sealed class RecordingLineageSink(ConcurrentQueue<LineageRecord> records) : ILineageSink
    {
        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken)
        {
            records.Enqueue(record);
            return Task.CompletedTask;
        }
    }

    private sealed class RecordingDeadLetterSink(ConcurrentQueue<DeadLetterEnvelope> deadLetters) : IDeadLetterSink
    {
        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken)
        {
            deadLetters.Enqueue(envelope);
            return Task.CompletedTask;
        }
    }
}
