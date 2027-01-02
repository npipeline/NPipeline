using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Execution;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Parallelism.Tests;

public sealed class DropNewestReportingTests
{
    [Fact]
    public async Task DroppedItems_AreCountedAndReported()
    {
        const int itemCount = 50;
        var drops = new DropRecorder();
        var offered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = 0;

        await using var context = new PipelineContext();
        context.Observability.ExecutionObserver = drops;

        await PipelineRunner.Create().RunAsync(new InlineDefinition(b =>
        {
            var source = b.AddSource(ct => Items(itemCount, offered, ct), "source");

            // Holds the only worker on its first item until the source has offered everything.
            var t = b.AddTransform<int, int>(async (x, ct) =>
            {
                await offered.Task.WaitAsync(ct);
                return x;
            }, "t");

            _ = t.RunParallel(b, o => o.MaxDegreeOfParallelism(1).MaxQueueLength(2).DropNewestOnBackpressure());
            _ = b.Connect(source, t).Connect(t, b.AddSink<int>(_ => { _ = Interlocked.Increment(ref received); }, "sink"));
        }), context);

        received.Should().BeInRange(1, 3, "at most one item is in progress and two are queued");
        drops.Count.Should().Be(itemCount - received);

        var metrics = context.GetParallelMetrics("t");
        metrics.DroppedNewest.Should().Be(itemCount - received);
        metrics.Enqueued.Should().Be(received);
    }

    private static async IAsyncEnumerable<int> Items(int count, TaskCompletionSource offered, [EnumeratorCancellation] CancellationToken ct)
    {
        for (var i = 0; i < count; i++)
        {
            ct.ThrowIfCancellationRequested();
            yield return i;
        }

        offered.SetResult();
        await Task.CompletedTask;
    }

    private sealed class InlineDefinition(Action<PipelineBuilder> define) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) => define(builder);
    }

    private sealed class DropRecorder : IExecutionObserver
    {
        private int _count;

        public int Count => Volatile.Read(ref _count);

        public void OnNodeStarted(NodeExecutionStarted e)
        {
        }

        public void OnNodeCompleted(NodeExecutionCompleted e)
        {
        }

        public void OnRetry(NodeRetryEvent e)
        {
        }

        public void OnDrop(QueueDropEvent e) => Interlocked.Increment(ref _count);

        public void OnQueueMetrics(QueueMetricsEvent e)
        {
        }
    }
}
