using Microsoft.Extensions.DependencyInjection;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Windowing;
using NPipeline.Execution;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Extensions.Parallelism;
using NPipeline.Nodes;
using NPipeline.Observability;
using NPipeline.Observability.DependencyInjection;
using NPipeline.Observability.Metrics;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Observability.Tests;

/// <summary>
///     Covers whose time a node's work time is. None of the observed nodes does any real work, and another node in the
///     pipeline takes at least <see cref="SlowMs" />, so a node that reports more than <see cref="IdleMs" /> has been
///     charged for someone else's.
/// </summary>
public sealed class NodeWorkTimeTests
{
    private const int ItemCount = 20;
    private const int DelayMs = 20;
    private const int SlowMs = ItemCount * DelayMs;
    private const int IdleMs = SlowMs / 4;

    [Theory]
    [InlineData("source")]
    [InlineData("tap")]
    [InlineData("transform")]
    [InlineData("batch")]
    [InlineData("unbatch")]
    [InlineData("filter")]
    public async Task ASlowSink_IsNotTheWorkOfTheNodesAboveIt(string node)
    {
        var metrics = await RunAsync(b =>
        {
            var source = b.AddSource(() => Enumerable.Range(0, ItemCount), "source");
            var tap = b.AddTap(new FastSink(), "tap");
            var transform = b.AddTransform<int, int>(x => x, "transform");
            var batch = b.AddBatcher<int>("batch", 1, TimeSpan.FromMinutes(1));
            var unbatch = b.AddReadOnlyCollectionUnbatcher<int>("unbatch");
            var filter = b.AddFilter<int>(_ => true, "filter");

            _ = b.Connect(source, tap).Connect(tap, transform).Connect(transform, batch).Connect(batch, unbatch)
                .Connect(unbatch, filter).Connect(filter, b.AddSink<int>(new SlowSink(), "sink"));
        });

        AssertIdle(metrics, node);
        Assert.True(metrics[node].OutputBlockDurationMs >= SlowMs / 2, $"'{node}' was blocked for only {metrics[node].OutputBlockDurationMs} ms");
    }

    [Theory]
    [InlineData(BoundedQueuePolicy.Block)]
    [InlineData(BoundedQueuePolicy.DropOldest)]
    [InlineData(BoundedQueuePolicy.DropNewest)]
    public async Task ASlowSink_IsNotTheWorkOfAParallelNodeAboveIt(BoundedQueuePolicy policy)
    {
        var metrics = await RunAsync(b =>
        {
            var source = b.AddSource(() => Enumerable.Range(0, ItemCount), "source");
            var parallel = b.AddTransform<int, int>(x => x, "parallel");
            _ = b.Connect(source, parallel).Connect(parallel, b.AddSink<int>(new SlowSink(), "sink"));

            _ = parallel.RunParallel(b, o =>
            {
                _ = o.MaxDegreeOfParallelism(2).MaxQueueLength(ItemCount);

                _ = policy switch
                {
                    BoundedQueuePolicy.DropOldest => o.DropOldestOnBackpressure(),
                    BoundedQueuePolicy.DropNewest => o.DropNewestOnBackpressure(),
                    _ => o.BlockOnBackpressure(),
                };
            });
        });

        AssertIdle(metrics, "parallel");
    }

    [Theory]
    [InlineData("aggregate")]
    [InlineData("join")]
    [InlineData("parallel")]
    public async Task ASlowSource_IsNotTheWorkOfTheNodesBelowIt(string node)
    {
        var metrics = await RunAsync(b =>
        {
            var source = b.AddSource<int>(new SlowSource(), "source");
            var aggregate = b.AddAggregate<Count, int, int, int>("aggregate");
            var join = b.AddJoin<Pair, int, string, int>("join");
            var parallel = b.AddTransform<int, int>(x => x, "parallel");
            _ = parallel.RunParallel(b, o => o.MaxDegreeOfParallelism(2));

            _ = b.Connect(source, aggregate).Connect(aggregate, b.AddSink<int>(new FastSink(), "counts"));
            _ = b.Connect(source, join).Connect(b.AddSource(() => new[] { "a" }, "other"), join).Connect(join, b.AddSink<int>(new FastSink(), "pairs"));
            _ = b.Connect(source, parallel).Connect(parallel, b.AddSink<int>(new FastSink(), "sink"));
        });

        AssertIdle(metrics, node);
        Assert.True(metrics["source"].WorkDurationMs >= SlowMs / 2, "the source did the waiting, so it is the source's work");
    }

    [Theory]
    [InlineData("source")]
    [InlineData("tap")]
    public async Task ANodeThatIsSlowToStart_IsNotTheWorkOfTheNodesAlreadyRunning(string node)
    {
        var metrics = await RunAsync(b =>
        {
            var source = b.AddSource(() => Enumerable.Range(0, ItemCount), "source");
            var tap = b.AddTap(new FastSink(), "tap");
            var sink = b.AddSink<int>(new SlowToStartSink(), "sink");
            _ = b.Connect(source, tap).Connect(tap, sink);
        });

        AssertIdle(metrics, node);
    }

    [Fact]
    public async Task ABusyParallelNode_ReportsTheTimeItWasBusy()
    {
        var metrics = await RunAsync(b =>
        {
            var source = b.AddSource(() => Enumerable.Range(0, ItemCount), "source");

            var parallel = b.AddTransform<int, int>(async (x, ct) =>
            {
                await Task.Delay(DelayMs, ct);
                return x;
            }, "parallel");

            _ = parallel.RunParallel(b, o => o.MaxDegreeOfParallelism(4));
            _ = b.Connect(source, parallel).Connect(parallel, b.AddSink<int>(new FastSink(), "sink"));
        });

        // Four workers share the delay, and the time they overlap counts once.
        Assert.InRange(metrics["parallel"].WorkDurationMs!.Value, SlowMs / 4 * 0.9, SlowMs * 0.9);
    }

    private static void AssertIdle(Dictionary<string, INodeMetrics> metrics, string node)
    {
        var work = metrics[node].WorkDurationMs;
        Assert.True(work < IdleMs, $"'{node}' reported {work} ms of work, but did none");
    }

    private static async Task<Dictionary<string, INodeMetrics>> RunAsync(Action<PipelineBuilder> define)
    {
        await using var provider = new ServiceCollection()
            .AddNPipeline()
            .AddNPipelineObservability(new ObservabilityExtensionOptions { AutoObserveAllNodes = true })
            .BuildServiceProvider();

        await using var context = provider.CreatePipelineContext();
        await provider.GetRequiredService<IPipelineRunner>().RunAsync(new InlineDefinition(define), context);

        return provider.GetRequiredService<IObservabilityCollector>().GetNodeMetrics().ToDictionary(m => m.NodeId);
    }

    private sealed class InlineDefinition(Action<PipelineBuilder> define) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) => define(builder);
    }

    private sealed class SlowSource : SourceNode<int>
    {
        public override IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken)
        {
            return new DataStream<int>(Produce());

            async IAsyncEnumerable<int> Produce()
            {
                for (var i = 0; i < ItemCount; i++)
                {
                    await Task.Delay(DelayMs, cancellationToken);
                    yield return i;
                }
            }
        }
    }

    private sealed class FastSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    private sealed class SlowSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
                await Task.Delay(DelayMs, cancellationToken);
        }
    }

    private sealed class SlowToStartSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await Task.Delay(SlowMs, cancellationToken);

            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    private sealed class Count() : AggregateNode<int, int, int>(
        new AggregateNodeConfiguration<int>(WindowAssigner.Tumbling(TimeSpan.FromMinutes(1))))
    {
        public override int GetKey(int item) => 0;

        public override int CreateAccumulator() => 0;

        public override int Accumulate(int accumulator, int item) => accumulator + 1;
    }

    private sealed class Pair : IJoinNode
    {
        public ValueTask<IAsyncEnumerable<object?>> ExecuteAsync(IAsyncEnumerable<object?> inputStream, PipelineContext context,
            CancellationToken cancellationToken = default)
        {
            return ValueTask.FromResult(Join());

            async IAsyncEnumerable<object?> Join()
            {
                await foreach (var item in inputStream.WithCancellation(cancellationToken))
                {
                    if (item is int)
                        yield return item;
                }
            }
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
