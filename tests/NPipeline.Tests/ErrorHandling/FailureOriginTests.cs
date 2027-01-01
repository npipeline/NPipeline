using System.Runtime.CompilerServices;
using AwesomeAssertions;
using Microsoft.Extensions.Logging;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Windowing;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Execution.Strategies;
using NPipeline.Extensions.Parallelism;
using NPipeline.Extensions.Testing;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using NPipeline.Tests.Reliability.Behavior;
using ParallelExecOptions = NPipeline.Extensions.Parallelism.ParallelOptions;

namespace NPipeline.Tests.ErrorHandling;

/// <summary>
///     A failed run names the node that threw. Outputs are lazy, so the exception surfaces in the sink reading at the end
///     of the chain, which used to be blamed for it.
/// </summary>
public sealed class FailureOriginTests
{
    [Theory]
    [InlineData("source")]
    [InlineData("first")]
    [InlineData("second")]
    [InlineData("sink")]
    public async Task AFailedRun_NamesTheNodeThatThrew(string failing)
    {
        await using var context = new PipelineContext();

        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource(() => FailIf(failing == "source"), "source");
            var first = b.AddTransform<int, int>(x => failing == "first" ? throw Boom() : x, "first");
            var second = b.AddTransform<int, int>(x => failing == "second" ? throw Boom() : x, "second");
            var sink = b.AddSink<int>(_ => ThrowIf(failing == "sink"), "sink");
            _ = b.Connect(source, first).Connect(first, second).Connect(second, sink);
        }, context);

        failure.NodeId.Should().Be(failing);
        failure.Message.Should().Contain($"'{failing}'");
        failure.InnerException.Should().BeOfType<FormatException>();
        failure.PipelineId.Should().Be(context.RunIdentity.PipelineId);

        context.NodeEnvironment.EnumerateNodeStatuses().Where(s => s.Value == NodeExecutionStatus.Failed).Select(s => s.Key)
            .Should().BeEquivalentTo(new[] { failing, "sink" }.Distinct(), "the sink did not finish either");
    }

    [Fact]
    public async Task AFailedRun_LogsTheNodeThatThrew()
    {
        var logger = new CapturingLogger();
        using var loggers = new SingleLoggerFactory(logger);
        await using var context = new PipelineContext(PipelineContextConfiguration.Default with { LoggerFactory = loggers });

        _ = await RunAndFailAsync(Linear(b => b.AddTransform<int, int>(_ => throw Boom(), "transform")), context);

        logger.LogEntries.Should().ContainSingle(e => e.Message!.StartsWith("Node {NodeId} failed"))
            .Which.Args![0].Should().Be("transform");
    }

    [Fact]
    public async Task AFailureANodeWrapsAndRethrows_KeepsItsOrigin()
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource(() => FailIf(true), "source");
            var rewrapping = b.AddStreamTransform<RewrappingNode, int, int>("rewrapping");
            _ = b.Connect(source, rewrapping).Connect(rewrapping, b.AddSink<int>(_ => { }, "sink"));
        });

        failure.NodeId.Should().Be("source");
        failure.InnerException.Should().BeOfType<InvalidDataException>("the exception that surfaced is still reported as it is");
    }

    [Theory]
    [InlineData("shared")]
    [InlineData("branch")]
    public async Task AFailureBelowOrAboveAFanOut_IsNamed(string failing)
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource<int>(() => [1, 2, 3], "source");
            var shared = b.AddTransform<int, int>(x => failing == "shared" ? throw Boom() : x, "shared");
            var branch = b.AddTransform<int, int>(x => failing == "branch" ? throw Boom() : x, "branch");

            _ = b.Connect(source, shared)
                .Connect(shared, branch)
                .Connect(branch, b.AddSink<int>(_ => { }, "sink-1"))
                .Connect(shared, b.AddSink<int>(_ => { }, "sink-2"));
        });

        failure.NodeId.Should().Be(failing);
    }

    [Fact]
    public async Task ARoutePredicateThatThrows_IsTheRoutesFailure()
    {
        var failure = await RunAndFailAsync(b =>
        {
            var route = b.AddRoute<int>("route");
            _ = b.Connect(b.AddSource<int>(() => [1], "source"), route);
            _ = b.ConnectWhen(route, b.AddSink<int>(_ => { }, "sink-1"), _ => throw Boom());
            _ = b.ConnectOtherwise(route, b.AddSink<int>(_ => { }, "sink-2"));
        });

        failure.NodeId.Should().Be("route");
    }

    [Theory]
    [InlineData("left")]
    [InlineData("join")]
    public async Task AFailureInOrAboveAJoin_IsNamed(string failing)
    {
        var failure = await RunAndFailAsync(b =>
        {
            var left = b.AddSource(() => FailIf(failing == "left").Select(id => new Left(id)), "left");
            var right = b.AddSource<Right>(() => [new Right(failing == "join" ? 1 : 2)], "right");
            var join = b.AddJoin<ThrowingJoin, Left, Right, int>("join");

            _ = b.Connect(left, join).Connect(right, join).Connect(join, b.AddSink<int>(_ => { }, "sink"));
        });

        failure.NodeId.Should().Be(failing);
    }

    [Theory]
    [InlineData("source")]
    [InlineData("aggregate")]
    public async Task AFailureInOrAboveAnAggregate_IsNamed(string failing)
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource<int>(() => failing == "source" ? Enumerable.Range(0, 1).Select<int, int>(_ => throw Boom()) : [1], "source");
            var aggregate = b.AddAggregate<ThrowingAggregate, int, int, int>("aggregate");
            _ = b.Connect(source, aggregate).Connect(aggregate, b.AddSink<int>(_ => { }, "sink"));
        });

        failure.NodeId.Should().Be(failing);
    }

    [Fact]
    public async Task ATappedSinkThatThrows_IsTheTapsFailure()
    {
        var failure = await RunAndFailAsync(Linear(b => b.AddTap(new ThrowingSink(), "tap")));

        failure.NodeId.Should().Be("tap");
    }

    [Theory]
    [InlineData("source")]
    [InlineData("parallel")]
    public async Task AFailureInOrAboveAParallelNode_IsNamed(string failing)
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource(() => FailIf(failing == "source"), "source");
            var parallel = b.AddTransform<int, int>(x => failing == "parallel" ? throw Boom() : x, "parallel");
            _ = b.WithExecutionStrategy(parallel, new BlockingParallelStrategy());
            _ = b.WithParallelOptions(parallel, new ParallelExecOptions(4));
            _ = b.Connect(source, parallel).Connect(parallel, b.AddSink<int>(_ => { }, "sink"));
        });

        failure.NodeId.Should().Be(failing);
    }

    [Theory]
    [InlineData("source")]
    [InlineData("restartable")]
    public async Task AFailureInOrAboveARestartableNode_IsNamed(string failing)
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource(() => FailIf(failing == "source"), "source");
            var restartable = b.AddTransform<int, int>(x => failing == "restartable" ? throw Boom() : x, "restartable");

            _ = b.WithResilience(restartable, o => o with
            {
                NodeRestart = new NodeRestartOptions { MaxRestarts = 2, Backoff = RetryBackoff.None },
            });

            _ = b.Connect(source, restartable).Connect(restartable, b.AddSink<int>(_ => { }, "sink"));
        });

        failure.NodeId.Should().Be(failing);
    }

    [Fact]
    public async Task ItemRetriesThatRunOut_NameTheNodeInTheFailureAndInItsCause()
    {
        var failure = await RunAndFailAsync(b =>
        {
            Linear(builder => builder.AddTransform<int, int>(_ => throw new TimeoutException(), "transform"))(b);
            _ = b.WithResilience(o => o with { ItemRetry = o.ItemRetry with { MaxRetries = 1, Backoff = RetryBackoff.None } });
        });

        failure.NodeId.Should().Be("transform");
        failure.InnerException.Should().BeOfType<RetryExhaustedException>().Which.NodeId.Should().Be("transform");
    }

    [Fact]
    public async Task ASourceThatFailsARetriedSink_IsNamedAndTheSinkKeepsItsAttempts()
    {
        var failure = await RunAndFailAsync(b =>
        {
            var sink = b.AddSink(new FailsToStartOnceSink(), "sink");
            _ = b.Connect(b.AddSource(new FailsOnFirstReadSource(), "source"), sink);
            _ = b.WithResilience(sink, o => o with { NodeRetry = new NodeRetryOptions { MaxRetries = 1, Backoff = RetryBackoff.None } });
        });

        failure.NodeId.Should().Be("source");
        failure.InnerException.Should().BeOfType<RetryExhaustedException>().Which.NodeId.Should().Be("sink", "the sink is what was retried");
    }

    [Fact]
    public async Task AnOutputThatThrowsWhenItIsReleased_IsNamed()
    {
        var failure = await RunAndFailAsync(b =>
        {
            var source = b.AddSource<int>(_ => ThrowsOnRelease(), "source");
            var transform = b.AddTransform<int, int>(x => x, "transform");
            _ = b.Connect(source, transform).Connect(transform, b.AddSink(new TakesOneItemSink(), "sink"));
        });

        failure.NodeId.Should().Be("source");
    }

    [Fact]
    public async Task ACancelledRun_BlamesNoNodeUpstream()
    {
        using var cancellation = new CancellationTokenSource();
        await using var context = new PipelineContext();

        var define = Linear(b => b.AddTransform<int, int>(_ =>
        {
            cancellation.Cancel();
            cancellation.Token.ThrowIfCancellationRequested();
            return 0;
        }, "transform"));

        var act = () => PipelineRunner.Create().RunAsync(new BehaviorPipeline(define), context, cancellation.Token);

        await act.Should().ThrowAsync<OperationCanceledException>();
        context.NodeEnvironment.GetNodeStatus("transform").Should().Be(NodeExecutionStatus.Completed);
    }

    [Fact]
    public async Task AnExceptionInstanceThrownAgainByAnotherRun_IsThatRunsFailure()
    {
        var shared = Boom();
        await using var context = new PipelineContext();

        var first = await RunAndFailAsync(Linear(b => b.AddTransform<int, int>(_ => throw shared, "first")), context);
        var second = await RunAndFailAsync(Linear(b => b.AddTransform<int, int>(_ => throw shared, "second")), context);

        first.NodeId.Should().Be("first");
        second.NodeId.Should().Be("second");
    }

    [Fact]
    public void Origins_KeepTheFirstNodeRecordedForAFailureAndForWhatWrapsIt()
    {
        var origins = new FailureOrigins();
        var failure = Boom();
        var wrapper = new InvalidDataException("wrapped", failure);

        origins.Find(failure).Should().BeNull();

        origins.Record(failure, "inner");
        origins.Record(failure, "outer");
        origins.Record(wrapper, "outer");

        origins.Find(failure).Should().Be("inner");
        origins.Find(wrapper).Should().Be("inner");
        origins.Find(Boom()).Should().BeNull("another exception is another failure");

        origins.Clear();
        origins.Find(failure).Should().BeNull();
    }

    private static Action<PipelineBuilder> Linear(Func<PipelineBuilder, TransformNodeHandle<int, int>> addNode) => b =>
    {
        var node = addNode(b);
        _ = b.Connect(b.AddSource<int>(() => [1], "source"), node).Connect(node, b.AddSink<int>(_ => { }, "sink"));
    };

    private static async Task<NodeExecutionException> RunAndFailAsync(Action<PipelineBuilder> define, PipelineContext? context = null)
    {
        var owned = context is null ? new PipelineContext() : null;

        try
        {
            var act = () => PipelineRunner.Create().RunAsync(new BehaviorPipeline(define), context ?? owned!);
            return (await act.Should().ThrowAsync<NodeExecutionException>()).Which;
        }
        finally
        {
            if (owned is not null)
                await owned.DisposeAsync();
        }
    }

    private static FormatException Boom() => new("boom");

    private static void ThrowIf(bool fail)
    {
        if (fail)
            throw Boom();
    }

    private static IEnumerable<int> FailIf(bool fail)
    {
        yield return 1;
        ThrowIf(fail);
    }

    private static async IAsyncEnumerable<int> ThrowsOnRelease()
    {
        try
        {
            yield return 1;
            await Task.Yield();
            yield return 2;
        }
        finally
        {
            ThrowIf(true);
        }
    }

    private sealed class RewrappingNode : IStreamTransformNode<int, int>, IExecutionStrategyProvider
    {
        public IExecutionStrategy DefaultExecutionStrategy => StreamPassthroughExecutionStrategy.Instance;

        public async IAsyncEnumerable<int> TransformAsync(IAsyncEnumerable<int> items, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await using var enumerator = items.GetAsyncEnumerator(cancellationToken);

            while (true)
            {
                try
                {
                    if (!await enumerator.MoveNextAsync())
                        yield break;
                }
                catch (Exception ex)
                {
                    throw new InvalidDataException("reading the input failed", ex);
                }

                yield return enumerator.Current;
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ThrowingSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
                throw Boom();
            }
        }
    }

    private sealed class FailsToStartOnceSink : SinkNode<int>
    {
        private bool _started;

        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            if (!_started)
            {
                _started = true;
                throw new TimeoutException("transient failure starting the sink");
            }

            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    private sealed class TakesOneItemSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
                break;
            }
        }
    }

    private sealed record Left(int Id);

    private sealed record Right(int Id);

    [KeySelector(typeof(Left), nameof(Left.Id))]
    [KeySelector(typeof(Right), nameof(Right.Id))]
    private sealed class ThrowingJoin : KeyedJoinNode<int, Left, Right, int>
    {
        public override int CreateOutput(Left item1, Right item2) => throw Boom();
    }

    private sealed class ThrowingAggregate() : AggregateNode<int, int, int>(new AggregateNodeConfiguration<int>(
        WindowAssigner.Tumbling(TimeSpan.FromMinutes(1)), _ => DateTimeOffset.UnixEpoch))
    {
        public override int GetKey(int item) => item;

        public override int CreateAccumulator() => 0;

        public override int Accumulate(int accumulator, int item) => throw Boom();
    }

    private sealed class SingleLoggerFactory(ILogger logger) : ILoggerFactory
    {
        public void AddProvider(ILoggerProvider provider)
        {
        }

        public ILogger CreateLogger(string categoryName) => logger;

        public void Dispose()
        {
        }
    }
}
