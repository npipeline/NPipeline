using System.Runtime.CompilerServices;
using System.Threading.Channels;
using AwesomeAssertions;
using Microsoft.Extensions.Time.Testing;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Strategies;
using NPipeline.Nodes;
using NPipeline.Observability;
using NPipeline.Pipeline;
using NPipeline.Tests.Nodes.Batching;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Execution.Strategies;

public sealed class BatchingExecutionStrategyTests
{
    [Fact]
    public async Task Batcher_FlushesPartialBatchOnTimeout()
    {
        var window = TimeSpan.FromMilliseconds(200);
        var clock = new BatchWindowClock();
        var sink = new CollectingSink<IReadOnlyCollection<int>>();
        using var cts = new CancellationTokenSource();

        var run = BehaviorPipeline.RunAsync(b =>
        {
            var s = b.AddSource<StreamingSource<int>, int>("source");
            var batch = b.AddBatcher<int>("batch", 10, window);
            var k = b.AddSink<CollectingSink<IReadOnlyCollection<int>>, IReadOnlyCollection<int>>("sink");
            _ = b.AddPreconfiguredNodeInstance(s.Id, StreamingSource<int>.Unbounded([1])).AddPreconfiguredNodeInstance(k.Id, sink);
            _ = b.SetPreconfiguredNodeInstance(batch.Id, new BatchingNode<int>(10, window, clock));
            _ = b.Connect(s, batch).Connect(batch, k);
        }, cancellationToken: cts.Token);

        _ = await clock.WaitForWindowAsync();
        var beforeWindowElapsed = sink.Items.Count;

        clock.Advance(window);
        await sink.FirstItemReceived.WaitAsync(TimeSpan.FromSeconds(30));
        await cts.CancelAsync();

        try
        {
            await run;
        }
        catch
        {
            // cancelled
        }

        beforeWindowElapsed.Should().Be(0);
        sink.Items.Should().ContainSingle().Which.Should().Equal(1);
    }

    [Fact]
    public async Task Batcher_DoesNotEmitBatchOfOneAfterIdleGap()
    {
        var window = TimeSpan.FromSeconds(1);
        var clock = new BatchWindowClock();
        var source = Channel.CreateUnbounded<int>();

        var strategy = new BatchingExecutionStrategy(10, window, clock);
        await using var input = new DataStream<int>(source.Reader.ReadAllAsync(), "input");
        var context = new PipelineContext();
        var node = new BatchingNode<int>(10, window, clock);

        await using var output = await strategy.ExecuteAsync(input, node, context, "batch", CancellationToken.None);
        var batching = CollectAsync();

        // The idle gap outlasts the window, so a window timed from the last emission would already have expired.
        clock.Advance(window * 1.5);
        var firstItemAt = clock.GetUtcNow();
        _ = source.Writer.TryWrite(1);
        var windowEndsAt = await clock.WaitForWindowAsync();

        clock.Advance(window * 0.9);
        _ = source.Writer.TryWrite(2);
        _ = source.Writer.TryWrite(3);
        source.Writer.Complete();

        var batches = await batching.WaitAsync(TimeSpan.FromSeconds(30));

        windowEndsAt.Should().Be(firstItemAt + window, "the window starts at the batch's first item");
        batches.Should().ContainSingle().Which.Should().Equal(1, 2, 3);

        async Task<List<IReadOnlyCollection<int>>> CollectAsync() => await output.ToListAsync();
    }

    [Fact]
    public async Task Batcher_DisposingWhileInputIdle_DoesNotThrowAndDisposesInput()
    {
        var disposed = false;

        async IAsyncEnumerable<int> OneItemThenIdleAsync([EnumeratorCancellation] CancellationToken ct)
        {
            try
            {
                yield return 1;
                await Task.Delay(Timeout.Infinite, ct);
                yield return 2;
            }
            finally
            {
                disposed = true;
            }
        }

        // A partial batch flushed on time leaves the producer blocked on the idle input when the consumer leaves.
        var strategy = new BatchingExecutionStrategy(2, TimeSpan.FromMilliseconds(50));
        await using var input = new DataStream<int>(OneItemThenIdleAsync(CancellationToken.None), "input");
        var context = new PipelineContext();
        var scope = new FailureRecordingScope();
        context.NodeEnvironment.NodeExecutionScopeRegistry.RegisterNodeObservabilityScope("batch", scope);
        var node = new BatchingNode<int>(2, TimeSpan.FromMilliseconds(50));

        await using var output = await strategy.ExecuteAsync(input, node, context, "batch", CancellationToken.None);
        var enumerator = output.GetAsyncEnumerator(CancellationToken.None);

        (await enumerator.MoveNextAsync()).Should().BeTrue();
        enumerator.Current.Should().Equal(1);

        var act = async () => await enumerator.DisposeAsync();
        await act.Should().NotThrowAsync();
        disposed.Should().BeTrue();
        scope.RecordedFailure.Should().BeNull("a consumer leaving early is not a failure of the batching node");
    }

    [Fact]
    public void Constructor_NegativeTimespan_Throws()
    {
        var act = () => new BatchingExecutionStrategy(10, TimeSpan.FromMilliseconds(-1));

        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task BatchAsync_SourceFailsMidWindow_EmitsPartialBatchThenThrows()
    {
        async IAsyncEnumerable<int> TwoItemsThenFailAsync([EnumeratorCancellation] CancellationToken ct = default)
        {
            yield return 1;
            yield return 2;
            await Task.Delay(20, ct);
            throw new InvalidOperationException("source failed");
        }

        var batches = new List<IReadOnlyCollection<int>>();

        var act = async () =>
        {
            await foreach (var batch in TwoItemsThenFailAsync().BatchAsync(10, TimeSpan.FromSeconds(5), new FakeTimeProvider()))
                batches.Add(batch);
        };

        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("source failed");
        batches.Should().ContainSingle().Which.Should().Equal(1, 2);
    }

    private sealed class FailureRecordingScope : IAutoObservabilityScope
    {
        public Exception? RecordedFailure { get; private set; }

        public void RecordItemCount(long processed, long emitted)
        {
        }

        public void IncrementProcessed()
        {
        }

        public void IncrementEmitted()
        {
        }

        public void RecordFailure(Exception exception) => RecordedFailure = exception;

        public Exception? GetFailureException() => RecordedFailure;

        public void AddInputWait(TimeSpan duration)
        {
        }

        public void Dispose()
        {
        }
    }
}
