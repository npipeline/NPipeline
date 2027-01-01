using NPipeline.DataFlow;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Connectors.Tests.Checkpointing;

/// <summary>
///     Runs source → transform → a sink that writes batches of ten, where either of the last two can fail. Until a batch is
///     full, the sink holds items that the source has already moved past.
/// </summary>
public sealed class CheckpointPipeline<T>(Func<T, int> id, string nodeName = "rows")
{
    public List<int> Written { get; } = [];

    public int? FailTransformAt { get; set; }

    public bool FailLastWrite { get; set; }

    public int? CancelAt { get; set; }

    /// <summary>The sink returns, successfully, once it has received this many items.</summary>
    public int? StopAfter { get; set; }

    /// <summary>Runs the pipeline, and returns whether it succeeded.</summary>
    public async Task<bool> RunAsync(ISourceNode<T> source)
    {
        var context = new PipelineContext();

        try
        {
            await PipelineRunner.Create().RunAsync(new Definition(this, source), context);
            return true;
        }
        catch (Exception error) when (error is OperationCanceledException || error.GetBaseException() is ExpectedFailureException)
        {
            return false;
        }
    }

    private sealed class Definition(CheckpointPipeline<T> owner, ISourceNode<T> source) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var rows = builder.AddSource(source, owner.NodeName);

            var transform = builder.AddTransform((T item) =>
            {
                if (owner.Id(item) == owner.FailTransformAt)
                    throw new ExpectedFailureException();

                if (owner.Id(item) == owner.CancelAt)
                    context.RequestCancellation();

                return item;
            }, "transform");

            var sink = builder.AddSink(new BatchingSink(owner), "sink");
            _ = builder.Connect(rows, transform);
            _ = builder.Connect(transform, sink);
        }
    }

    private string NodeName => nodeName;

    private int Id(T item) => id(item);

    private sealed class BatchingSink(CheckpointPipeline<T> owner) : SinkNode<T>
    {
        public override async Task ConsumeAsync(IDataStream<T> input, PipelineContext context, CancellationToken cancellationToken)
        {
            var batch = new List<int>();
            var received = 0;

            await foreach (var item in input.WithCancellation(cancellationToken))
            {
                batch.Add(owner.Id(item));

                if (++received == owner.StopAfter)
                    break;

                if (batch.Count < 10)
                    continue;

                owner.Written.AddRange(batch);
                batch.Clear();
            }

            if (owner.FailLastWrite)
                throw new ExpectedFailureException();

            owner.Written.AddRange(batch);
        }
    }

    private sealed class ExpectedFailureException : Exception;
}
