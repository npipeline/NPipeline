using System.Runtime.CompilerServices;
using AwesomeAssertions;
using Microsoft.Extensions.Logging;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.Branching;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Windowing;
using NPipeline.Execution;
using NPipeline.Execution.Annotations;
using NPipeline.Extensions.Testing;
using NPipeline.Graph;
using NPipeline.Graph.Validation;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Execution.Orchestration;

/// <summary>
///     Covers how much a fan-out buffers for each edge when nothing is configured: a bounded amount, unless a node below
///     it may leave one edge unread while it waits for another, in which case a full buffer would hang the run.
/// </summary>
public sealed class FanOutBufferingTests
{
    // Several times the default capacity, so a run that depends on an unbounded buffer hangs if it is given a bounded one.
    private const int ItemCount = 5_000;

    private static readonly TimeSpan HangTimeout = TimeSpan.FromSeconds(20);

    [Fact]
    public async Task ByDefault_TheSourceStaysWithinTheBufferOfTheSlowestSink()
    {
        var source = new LagRecordingSource(ItemCount);
        var slow = new StalledSink(source);

        var metrics = await RunAsync(b =>
        {
            var s = b.AddSource<LagRecordingSource, int>("s");
            _ = b.AddPreconfiguredNodeInstance(s.Id, source);
            _ = b.Connect(s, AddSink(b, "fast", new CountingSink())).Connect(s, AddSink(b, "slow", slow));
        });

        slow.Count.Should().Be(ItemCount);
        metrics.PerSubscriberCapacity.Should().Be(BranchOptions.DefaultPerSubscriberBufferCapacity);

        // The buffer, plus the item the pump holds and the one the sink holds.
        source.LargestLag.Should().BeLessThanOrEqualTo(BranchOptions.DefaultPerSubscriberBufferCapacity + 2);
    }

    [Theory]
    [InlineData(64, 64)]
    [InlineData(0, null)]
    public async Task TheGlobalCapacity_ReplacesTheDefault(int configured, int? expected)
    {
        var metrics = await RunAsync(b =>
        {
            var s = AddSource(b, "s");
            _ = b.Connect(s, AddSink(b, "k1", new CountingSink())).Connect(s, AddSink(b, "k2", new CountingSink()));
            _ = b.SetGlobalAnnotation(ExecutionAnnotationKeys.GlobalBranchingCapacityKey, configured);
        });

        metrics.PerSubscriberCapacity.Should().Be(expected);
    }

    [Fact]
    public async Task ANodeCanOptOutOfTheBound()
    {
        var logger = new CapturingLogger();

        var metrics = await RunAsync(b =>
        {
            var s = AddSource(b, "s");
            _ = b.Connect(s, AddSink(b, "k1", new CountingSink())).Connect(s, AddSink(b, "k2", new CountingSink()));
            _ = b.WithBranchOptions(s.Id, new BranchOptions(null));
        }, logger);

        metrics.PerSubscriberCapacity.Should().BeNull();
        Warnings(logger).Should().BeEmpty("the capacity was chosen, not fallen back to");
    }

    public static TheoryData<string> ShapesThatNeedAnUnboundedEdge =>
        [.. UnboundedShapes.Keys];

    [Theory]
    [MemberData(nameof(ShapesThatNeedAnUnboundedEdge))]
    public async Task AGraphThatReadsItsEdgesOutOfStep_StaysUnboundedAndCompletes(string shape)
    {
        var logger = new CapturingLogger();

        var metrics = await RunAsync(UnboundedShapes[shape], logger);

        metrics.PerSubscriberCapacity.Should().BeNull();
        Warnings(logger).Should().NotBeEmpty("unbounded buffering that nobody asked for must be visible");
        Warnings(logger).Should().OnlyHaveUniqueItems();
    }

    [Fact]
    public async Task TheGlobalCapacity_DoesNotApplyWhereItWouldHang()
    {
        var metrics = await RunAsync(b =>
        {
            UnboundedShapes["concatenated branches"](b);
            _ = b.SetGlobalAnnotation(ExecutionAnnotationKeys.GlobalBranchingCapacityKey, 16);
        });

        metrics.PerSubscriberCapacity.Should().BeNull();
    }

    public static TheoryData<string> ShapesThatReadInStep =>
        [.. BoundedShapes.Keys];

    [Theory]
    [MemberData(nameof(ShapesThatReadInStep))]
    public async Task AGraphThatReadsItsEdgesInStep_IsBoundedAndCompletes(string shape)
    {
        var logger = new CapturingLogger();

        var metrics = await RunAsync(BoundedShapes[shape], logger);

        metrics.PerSubscriberCapacity.Should().Be(BranchOptions.DefaultPerSubscriberBufferCapacity);
        Warnings(logger).Should().BeEmpty();
    }

    private static readonly Dictionary<string, Action<PipelineBuilder>> UnboundedShapes = new()
    {
        ["concatenated branches"] = b =>
        {
            var s = AddSource(b, "s");
            var left = b.AddTransform<int, int>(x => x, "left");
            var right = b.AddTransform<int, int>(x => x, "right");
            var k = b.AddSink<ConcatenatingSink, int>("k");
            _ = b.Connect(s, left).Connect(s, right).Connect(left, k).Connect(right, k);
        },

        // No single node's branches rejoin: each sink waits on a different source first.
        ["two sources concatenated in opposite orders"] = b =>
        {
            var s = AddSource(b, "s");
            var other = AddSource(b, "other");
            var k1 = b.AddSink<ConcatenatingSink, int>("k1");
            var k2 = b.AddSink<ConcatenatingSink, int>("k2");
            _ = b.Connect(s, k1).Connect(other, k1).Connect(other, k2).Connect(s, k2);
        },

        ["custom merge"] = b =>
        {
            var s = AddSource(b, "s");
            var left = b.AddTransform<int, int>(x => x, "left");
            var right = b.AddTransform<int, int>(x => x, "right");
            var merge = b.AddTransform<LastInputFirstMerge, int, int>("merge");
            _ = b.Connect(s, left).Connect(s, right).Connect(left, merge).Connect(right, merge).Connect(merge, AddSink(b, "k", new CountingSink()));
        },

        // The next three drain the source while the graph is still being started, before the sibling sink reads.
        ["aggregate that returns one value"] = b =>
        {
            var s = AddSource(b, "s");
            var sum = b.AddAggregate<SumNode, int, int, int>("sum");
            _ = b.Connect(s, sum).Connect(sum, AddSink(b, "total", new CountingSink())).Connect(s, AddSink(b, "k", new CountingSink()));
        },

        ["join that reads ahead"] = b =>
        {
            var s = AddSource(b, "s");
            var other = b.AddSource(() => new[] { "x" }, "other");
            var join = b.AddJoin<ReadAheadJoin, int, string, int>("join");
            _ = b.Connect(s, join).Connect(other, join).Connect(join, AddSink(b, "joined", new CountingSink()));
            _ = b.Connect(s, AddSink(b, "k", new CountingSink()));
        },

        ["execution strategy that reads ahead"] = b =>
        {
            var s = AddSource(b, "s");
            var t = b.AddTransform<int, int>(x => x, "t");
            _ = b.WithExecutionStrategy(t, new ReadAheadStrategy());
            _ = b.Connect(s, t).Connect(t, AddSink(b, "k1", new CountingSink())).Connect(s, AddSink(b, "k2", new CountingSink()));
        },

        ["output that nothing reads"] = b =>
        {
            var s = AddSource(b, "s");
            _ = b.WithValidationMode(GraphValidationMode.Off);
            _ = b.Connect(s, b.AddTransform<int, int>(x => x, "unread")).Connect(s, AddSink(b, "k", new CountingSink()));
        },
    };

    private static readonly Dictionary<string, Action<PipelineBuilder>> BoundedShapes = new()
    {
        ["interleaved branches"] = b =>
        {
            var s = AddSource(b, "s");
            var left = b.AddTransform<int, int>(x => x, "left");
            var right = b.AddTransform<int, int>(x => x, "right");
            var k = AddSink(b, "k", new CountingSink());
            _ = b.Connect(s, left).Connect(s, right).Connect(left, k).Connect(right, k);
        },

        ["concatenation upstream of the fan-out"] = b =>
        {
            var first = b.AddSource(() => Enumerable.Range(0, 10), "first");
            var second = b.AddSource(() => Enumerable.Range(0, 10), "second");
            var s = b.AddTransform<ConcatenatingTransform, int, int>("s");
            _ = b.Connect(first, s).Connect(second, s);
            _ = b.Connect(s, AddSink(b, "k1", new CountingSink())).Connect(s, AddSink(b, "k2", new CountingSink()));
        },

        ["streaming aggregate beside a sink"] = b =>
        {
            var s = AddSource(b, "s");
            var count = b.AddAggregate<StreamingCountNode, int, int, int>("count");
            _ = b.Connect(s, count).Connect(count, AddSink(b, "counts", new CountingSink())).Connect(s, AddSink(b, "k", new CountingSink()));
        },

        ["restartable node beside a sink"] = b =>
        {
            var s = AddSource(b, "s");
            var t = b.AddTransform<int, int>(x => x, "t");
            _ = b.WithResilience(t, o => o with { NodeRestart = new NodeRestartOptions { MaxRestarts = 1 } });
            _ = b.Connect(s, t).Connect(t, AddSink(b, "k1", new CountingSink())).Connect(s, AddSink(b, "k2", new CountingSink()));
        },
    };

    private static async Task<BranchMetrics> RunAsync(Action<PipelineBuilder> define, ILogger? logger = null)
    {
        using var cts = new CancellationTokenSource(HangTimeout);

        await using var context = new PipelineContext(new PipelineContextConfiguration(
            LoggerFactory: logger is null
                ? null
                : new SingleLoggerFactory(logger)));

        var run = PipelineRunner.Create().RunAsync(new BehaviorPipeline(define), context, cts.Token);
        (await Task.WhenAny(run, Task.Delay(HangTimeout, CancellationToken.None))).Should().BeSameAs(run, "the run must not hang");
        await run;

        return context.GetBranchMetrics("s")!;
    }

    private static List<string> Warnings(CapturingLogger logger) =>
    [
        .. logger.LogEntries
            .Where(e => e.LogLevel >= LogLevel.Warning)
            .Select(e => $"{e.Message} {string.Join('|', e.Args ?? [])}"),
    ];

    private static SourceNodeHandle<int> AddSource(PipelineBuilder b, string name) =>
        b.AddSource(() => Enumerable.Range(0, ItemCount), name);

    private static SinkNodeHandle<int> AddSink(PipelineBuilder b, string name, SinkNode<int> sink) => b.AddSink<int>(sink, name);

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

    private sealed class CountingSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    [MergeStrategy(MergeType.Concatenate)]
    private sealed class ConcatenatingSink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    [MergeStrategy(MergeType.Concatenate)]
    private sealed class ConcatenatingTransform : TransformNode<int, int>
    {
        public override ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken) => new(item);
    }

    /// <summary>
    ///     Reads its inputs to the end one at a time, last first.
    /// </summary>
    private sealed class LastInputFirstMerge : TransformNode<int, int>, ICustomMergeNode<int>
    {
        public Task<IDataStream<int>> MergeAsync(IEnumerable<IDataStream> pipes, CancellationToken cancellationToken) =>
            Task.FromResult<IDataStream<int>>(new DataStream<int>(Read(pipes.Cast<IDataStream<int>>().Reverse(), cancellationToken), "merged"));

        public override ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken) => new(item);

        private static async IAsyncEnumerable<int> Read(IEnumerable<IDataStream<int>> pipes, [EnumeratorCancellation] CancellationToken ct)
        {
            foreach (var pipe in pipes)
            {
                await foreach (var item in pipe.WithCancellation(ct))
                    yield return item;
            }
        }
    }

    private sealed class SumNode : IAggregateNode
    {
        public async ValueTask<object?> ExecuteAsync(IAsyncEnumerable<object?> inputStream, CancellationToken cancellationToken = default)
        {
            var sum = 0;

            await foreach (var item in inputStream.WithCancellation(cancellationToken))
                sum += (int)item!;

            return sum;
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class StreamingCountNode() : AggregateNode<int, int, int>(new AggregateNodeConfiguration<int>(
        WindowAssigner.Tumbling(TimeSpan.FromMinutes(1))))
    {
        public override int GetKey(int item) => item % 10;

        public override int CreateAccumulator() => 0;

        public override int Accumulate(int accumulator, int item) => accumulator + 1;
    }

    private sealed class ReadAheadJoin : IJoinNode
    {
        public async ValueTask<IAsyncEnumerable<object?>> ExecuteAsync(IAsyncEnumerable<object?> inputStream, PipelineContext context,
            CancellationToken cancellationToken = default)
        {
            var items = new List<object?>();

            await foreach (var item in inputStream.WithCancellation(cancellationToken))
            {
                if (item is int)
                    items.Add(item);
            }

            return items.ToAsyncEnumerable();
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ReadAheadStrategy : IExecutionStrategy
    {
        public async Task<IDataStream<TOut>> ExecuteAsync<TIn, TOut>(IDataStream<TIn> input, ITransformNode<TIn, TOut> node, PipelineContext context,
            string nodeId, CancellationToken cancellationToken)
        {
            var results = new List<TOut>();

            await foreach (var item in input.WithCancellation(cancellationToken))
                results.Add(await node.TransformAsync(item, context, cancellationToken));

            return new NPipeline.DataFlow.DataStreams.InMemoryDataStream<TOut>(results, "read-ahead");
        }
    }

    /// <summary>
    ///     Records how far it got ahead of the sink that is furthest behind.
    /// </summary>
    private sealed class LagRecordingSource(int count) : SourceNode<int>
    {
        private readonly TaskCompletionSource _finished = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _consumed;

        public int LargestLag { get; private set; }

        public Task Finished => _finished.Task;

        public void Consumed() => Interlocked.Increment(ref _consumed);

        public override IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new DataStream<int>(Produce(), "lag-recording");

        private async IAsyncEnumerable<int> Produce()
        {
            for (var i = 0; i < count; i++)
            {
                LargestLag = Math.Max(LargestLag, i - Volatile.Read(ref _consumed));
                yield return i;
            }

            _ = _finished.TrySetResult();
            await Task.CompletedTask;
        }
    }

    /// <summary>
    ///     Gives the source time to run to its end before reading anything. A bounded buffer holds the source back instead.
    /// </summary>
    private sealed class StalledSink(LagRecordingSource source) : SinkNode<int>
    {
        public int Count { get; private set; }

        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            _ = await Task.WhenAny(source.Finished, Task.Delay(500, cancellationToken));

            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
                source.Consumed();
                Count++;
            }
        }
    }
}
