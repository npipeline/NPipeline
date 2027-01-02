using System.Collections.Concurrent;
using AwesomeAssertions;
using NPipeline.ErrorHandling;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Nodes.Branch;

/// <summary>
///     What a run does with an item whose branch handler failed: the same things it does for any transform.
/// </summary>
public sealed class BranchErrorHandlingTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    public async Task AHandlerFailure_FailsTheRun_WhetherOrNotNodeRestartIsOn(int maxRestarts)
    {
        var calls = 0;

        var act = () => RunAsync([1], new CollectingSink<int>(), o => o with
        {
            NodeRestart = new NodeRestartOptions { MaxRestarts = maxRestarts, Backoff = RetryBackoff.None },
        }, _ =>
        {
            calls++;
            throw new FormatException("handler");
        });

        Chain((await act.Should().ThrowAsync<Exception>()).Which).Should().Contain(e => e is BranchHandlerException);
        calls.Should().Be(maxRestarts + 1);
    }

    [Theory]
    [InlineData(BranchErrorHandlingMode.RouteToErrorHandler)]
    [InlineData(BranchErrorHandlingMode.CollectAndThrow)]
    public async Task ARetry_RunsOnlyTheHandlersThatFailed(BranchErrorHandlingMode mode)
    {
        var sink = new CollectingSink<int>();
        int[] calls = [0, 0, 0];

        // Classifier All, because an aggregate of several failures is not transient by default.
        await RunAsync([1], sink, o => o with { ItemRetry = new ItemRetryOptions { MaxRetries = 3, Classifier = RetryClassifier.All } }, mode,
            _ => Count(calls, 0, 0),
            _ => Count(calls, 1, 1),
            _ => Count(calls, 2, 2));

        calls.Should().Equal(1, 2, 3);
        sink.Items.Should().Equal(1);
    }

    [Fact]
    public async Task ATransientHandlerFailure_IsRetriedByTheDefaultClassifier()
    {
        var sink = new CollectingSink<int>();
        int[] calls = [0];

        await RunAsync([1], sink, o => o with { ItemRetry = new ItemRetryOptions { MaxRetries = 1 } }, _ => Count(calls, 0, 1));

        calls.Should().Equal(2);
        sink.Items.Should().Equal(1);
    }

    [Fact]
    public async Task ThePolicy_IsAskedAboutTheItem_AndCanSkipIt()
    {
        var policy = new SkipsBranchFailures();
        var sink = new CollectingSink<int>();

        await BehaviorPipeline.RunAsync(b =>
        {
            Wire(b, [1, 2, 3], sink, BranchErrorHandlingMode.RouteToErrorHandler,
                x => x == 2 ? throw new FormatException() : Task.CompletedTask);

            _ = b.AddResiliencePolicy(policy);
        });

        sink.Items.Should().Equal(1, 3);
        policy.Failures.Should().ContainSingle().Which.FailedItem.Should().Be(2);
    }

    [Fact]
    public async Task AnItemWhoseHandlerFailed_CanBeDeadLettered()
    {
        var deadLetters = new CollectingDeadLetterSink();
        var sink = new CollectingSink<int>();

        await BehaviorPipeline.RunAsync(b =>
        {
            Wire(b, [1, 2, 3], sink, BranchErrorHandlingMode.RouteToErrorHandler,
                x => x == 2 ? throw new FormatException() : Task.CompletedTask);

            _ = b.AddDeadLetterSink(deadLetters).WithResilience(o => o with { OnItemFailure = ItemFailureAction.DeadLetter });
        });

        sink.Items.Should().Equal(1, 3);
        deadLetters.Envelopes.Should().ContainSingle().Which.Item.Should().Be(2);
    }

    [Fact]
    public async Task LogAndContinue_PassesTheItemOn()
    {
        var sink = new CollectingSink<int>();

        await RunAsync([1, 2], sink, o => o, BranchErrorHandlingMode.LogAndContinue, _ => throw new FormatException());

        sink.Items.Should().Equal(1, 2);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CancellingTheRun_CancelsTheTokenOfAHandler(bool several)
    {
        using var cts = new CancellationTokenSource();
        var sink = new CollectingSink<int>();

        async Task Handler(int item, CancellationToken ct)
        {
            await cts.CancelAsync();
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
        }

        var run = BehaviorPipeline.RunAsync(b =>
        {
            var s = b.AddSource<int>(() => [1, 2], "source");
            var branch = several ? b.AddBranch<int>([Handler, Handler], "branch") : b.AddBranch<int>(Handler, "branch");
            var k = b.AddSink<CollectingSink<int>, int>("sink");
            _ = b.AddPreconfiguredNodeInstance(k.Id, sink).Connect(s, branch).Connect(branch, k);
        }, cancellationToken: cts.Token);

        await run.Invoking(r => r.WaitAsync(TimeSpan.FromSeconds(10))).Should().ThrowAsync<OperationCanceledException>();
        sink.Items.Should().BeEmpty();
    }

    private static Task Count(int[] calls, int handler, int failures) =>
        ++calls[handler] <= failures ? throw new TimeoutException($"handler {handler}") : Task.CompletedTask;

    private static Task RunAsync(int[] items, CollectingSink<int> sink, Func<PipelineResilienceOptions, PipelineResilienceOptions> options,
        params Func<int, Task>[] handlers) => RunAsync(items, sink, options, BranchErrorHandlingMode.RouteToErrorHandler, handlers);

    private static Task RunAsync(int[] items, CollectingSink<int> sink, Func<PipelineResilienceOptions, PipelineResilienceOptions> options,
        BranchErrorHandlingMode mode, params Func<int, Task>[] handlers) =>
        BehaviorPipeline.RunAsync(b =>
        {
            // No backoff by default, so the tests that retry take no time.
            _ = b.WithOptimizationProfile(NPipeline.Configuration.PipelineOptimizationProfile.HighThroughput);
            Wire(b, items, sink, mode, handlers);
            _ = b.WithResilience(options);
        });

    private static void Wire(PipelineBuilder builder, int[] items, CollectingSink<int> sink, BranchErrorHandlingMode mode, params Func<int, Task>[] handlers)
    {
        var s = builder.AddSource<int>(() => items, "source");
        var branch = builder.AddBranch<int>(handlers, "branch", mode);
        var k = builder.AddSink<CollectingSink<int>, int>("sink");
        _ = builder.AddPreconfiguredNodeInstance(k.Id, sink).Connect(s, branch).Connect(branch, k);
    }

    private static IEnumerable<Exception> Chain(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            yield return current;
        }
    }

    private sealed class SkipsBranchFailures : ResiliencePolicyBase
    {
        private readonly ConcurrentQueue<BranchHandlerException> _failures = new();

        public IReadOnlyList<BranchHandlerException> Failures => [.. _failures];

        public override ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken)
        {
            if (failure.Exception is not BranchHandlerException branch)
                return base.DecideItemFailureAsync(failure, cancellationToken);

            _failures.Enqueue(branch);
            return ValueTask.FromResult(ResilienceDecision.Skip);
        }
    }
}
