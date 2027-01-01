using AwesomeAssertions;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Lineage;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Lineage.Tests;

/// <summary>
///     With item-level lineage on, every node's output is unwrapped and wrapped again between nodes. A failed run must
///     still name the node that threw.
/// </summary>
public sealed class FailureOriginLineageTests
{
    [Theory]
    [InlineData("source")]
    [InlineData("transform")]
    [InlineData("sink")]
    public async Task AFailedRun_WithItemLevelLineage_NamesTheNodeThatThrew(string failing)
    {
        var runner = new PipelineRunnerBuilder().UseLineage().Build();
        var records = new CountingLineageSink();
        await using var context = new PipelineContext();

        var run = () => runner.RunAsync(new FailingPipeline(failing, records), context);

        (await run.Should().ThrowAsync<NodeExecutionException>()).Which.NodeId.Should().Be(failing);
        records.Count.Should().BePositive("items must have travelled in lineage packets for the test to mean anything");
    }

    private sealed class FailingPipeline(string failing, ILineageSink records) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.EnableItemLevelLineage(o => o with { SampleEvery = 1 });
            _ = builder.AddLineageSink(records);

            var source = builder.AddSource(Numbers, "source");
            var transform = builder.AddTransform<int, int>(x => FailOnTwo("transform", x), "transform");
            var sink = builder.AddSink<int>(x => _ = FailOnTwo("sink", x), "sink");
            _ = builder.Connect(source, transform).Connect(transform, sink);
        }

        private IEnumerable<int> Numbers() => Enumerable.Range(1, 3).Select(x => FailOnTwo("source", x));

        private int FailOnTwo(string nodeId, int item) => nodeId == failing && item == 2
            ? throw new FormatException()
            : item;
    }

    private sealed class CountingLineageSink : ILineageSink
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken)
        {
            _ = Interlocked.Increment(ref _count);
            return Task.CompletedTask;
        }
    }
}
