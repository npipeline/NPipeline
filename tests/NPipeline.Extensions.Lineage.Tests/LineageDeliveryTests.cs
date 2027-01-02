using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Attributes.Lineage;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow.Windowing;
using NPipeline.Execution;
using NPipeline.Execution.Strategies;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Lineage.Tests;

/// <summary>
///     Lineage describes a run; it must never change what the run delivers.
/// </summary>
public sealed class LineageDeliveryTests
{
    public enum Node
    {
        Unbatch,
        UnbatchReadOnly,
        SelectMany,
        Batch,
        Filter,
        Aggregate,
        Join,
        StreamExpand,
        StreamExpandDeclared,
        StreamFilter,
        StreamFilterDeclared,
        StreamSum,
        StreamTakeFirst,
    }

    public enum Mode
    {
        Complete,
        Fast,
        CappedDegrade,
        CappedWarnContinue,
    }

    // More than the lineage adapter reads ahead, so a mapping that waits for an input the node has not read would hang.
    private const int Batches = 200;

    public static TheoryData<Node, Mode> EveryNodeInEveryMode
    {
        get
        {
            var data = new TheoryData<Node, Mode>();

            foreach (var node in Enum.GetValues<Node>())
            foreach (var mode in Enum.GetValues<Mode>())
                data.Add(node, mode);

            return data;
        }
    }

    [Theory]
    [MemberData(nameof(EveryNodeInEveryMode))]
    public async Task Lineage_DoesNotChangeWhatIsDelivered(Node node, Mode mode)
    {
        var options = mode switch
        {
            Mode.Complete => LineageOptions.CompleteLineage,
            Mode.Fast => LineageOptions.FastLineage,
            Mode.CappedDegrade => LineageOptions.CompleteLineage with { MaterializationCap = 3, OverflowPolicy = LineageOverflowPolicy.Degrade },
            _ => LineageOptions.CompleteLineage with { MaterializationCap = 3, OverflowPolicy = LineageOverflowPolicy.WarnContinue },
        };

        var without = await LineageTestRun.RunAsync(builder => Define(builder, node), null);
        var with = await LineageTestRun.RunAsync(builder => Define(builder, node), options);

        without.Delivered.Should().NotBeEmpty();
        Describe(with).Should().BeEquivalentTo(Describe(without), o => o.WithStrictOrdering());

        static IEnumerable<string> Describe(LineageTestRun run) =>
            run.Delivered.Select(static item => item is IEnumerable<int> batch ? string.Join(",", batch) : item?.ToString() ?? "null");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    [InlineData(11)]
    [InlineData(12)]
    [InlineData(13)]
    public async Task Cap_AtOrNearTheItemCount_DeliversEveryItem(int cap)
    {
        foreach (var policy in new[] { LineageOverflowPolicy.Degrade, LineageOverflowPolicy.WarnContinue })
        {
            var run = await LineageTestRun.RunAsync(builder =>
            {
                var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 4).Select(ToBatch).ToArray(), "source");
                var expand = builder.AddStreamTransform<DeclaredExpand, IEnumerable<int>, int>("expand");
                builder.Connect(source, expand).Connect(expand, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
            }, LineageTestRun.Everything with { MaterializationCap = cap, OverflowPolicy = policy });

            run.Delivered.Cast<int>().Should().Equal(Enumerable.Range(0, 12), $"no item may be lost with a cap of {cap} and {policy}");
        }
    }

    [Fact]
    public async Task Strict_FailsTheRun_WhenAOneToOneNodeEmitsMoreThanItReads()
    {
        var act = async () => await LineageTestRun.RunAsync(builder => Define(builder, Node.StreamExpand), LineageTestRun.Everything with { Strict = true });

        (await act.Should().ThrowAsync<Exception>()).Which.GetBaseException().Should().BeOfType<InvalidOperationException>()
            .Which.Message.Should().Contain("cardinality mismatch");
    }

    [Fact]
    public async Task Mismatch_IsReportedWithTotals()
    {
        LineageMismatchContext? mismatch = null;

        _ = await LineageTestRun.RunAsync(builder => Define(builder, Node.StreamExpand), LineageTestRun.Everything with { OnMismatch = m => mismatch = m });

        mismatch.Should().NotBeNull();
        mismatch!.InputCount.Should().Be(Batches);
        mismatch.OutputCount.Should().Be(Batches * 3);
    }

    private static IEnumerable<int> ToBatch(int i) => [i * 3, i * 3 + 1, i * 3 + 2];

    private static void Define(PipelineBuilder builder, Node node)
    {
        var batches = Enumerable.Range(0, Batches).Select(ToBatch).ToArray();
        var numbers = Enumerable.Range(0, Batches).ToArray();

        switch (node)
        {
            case Node.Unbatch:
                Chain(builder, batches, builder.AddUnbatcher<int>("node"));
                break;
            case Node.UnbatchReadOnly:
                Chain(builder, batches.Select(static b => (IReadOnlyCollection<int>)[.. b]).ToArray(), builder.AddReadOnlyCollectionUnbatcher<int>("node"));
                break;
            case Node.SelectMany:
                Chain(builder, batches, builder.AddSelectMany((IEnumerable<int> b) => b, "node"));
                break;
            case Node.Batch:
                Chain(builder, numbers, builder.AddBatcher<int>("node", 3, TimeSpan.FromMinutes(1)));
                break;
            case Node.Filter:
                Chain(builder, numbers, builder.AddFilter((int i) => i % 3 == 0, "node"));
                break;
            case Node.Aggregate:
                var aggregate = builder.AddAggregate<CountByThree, int, int>("node");
                Chain(builder, numbers, aggregate, aggregate);
                break;
            case Node.Join:
                var join = builder.AddJoin<SameIdJoin, Left, Right, string>("node");
                builder.Connect(LineageTestRun.AddItems(builder, numbers.Select(static i => new Left(i)).ToArray(), "left"), join);
                builder.Connect(LineageTestRun.AddItems(builder, numbers.Select(static i => new Right(i)).ToArray(), "right"), join);
                builder.Connect(join, LineageTestRun.AddRecordingSink<string>(builder, "sink"));
                break;
            case Node.StreamExpand:
                Chain(builder, batches, builder.AddStreamTransform<Expand, IEnumerable<int>, int>("node"));
                break;
            case Node.StreamExpandDeclared:
                Chain(builder, batches, builder.AddStreamTransform<DeclaredExpand, IEnumerable<int>, int>("node"));
                break;
            case Node.StreamFilter:
                Chain(builder, numbers, builder.AddStreamTransform<KeepThirds, int, int>("node"));
                break;
            case Node.StreamFilterDeclared:
                Chain(builder, numbers, builder.AddStreamTransform<DeclaredKeepThirds, int, int>("node"));
                break;
            case Node.StreamSum:
                Chain(builder, numbers, builder.AddStreamTransform<Sum, int, int>("node"));
                break;
            case Node.StreamTakeFirst:
                Chain(builder, numbers, builder.AddStreamTransform<TakeFirst, int, int>("node"));
                break;
            default:
                throw new ArgumentOutOfRangeException(nameof(node), node, null);
        }
    }

    private static void Chain<TIn, TOut>(PipelineBuilder builder, IReadOnlyList<TIn> items, TransformNodeHandle<TIn, TOut> node) =>
        Chain<TIn, TOut>(builder, items, node, node);

    private static void Chain<TIn, TOut>(PipelineBuilder builder, IReadOnlyList<TIn> items, IInputNodeHandle<TIn> input, IOutputNodeHandle<TOut> output) =>
        builder.Connect(LineageTestRun.AddItems(builder, items, "source"), input)
            .Connect(output, LineageTestRun.AddRecordingSink<TOut>(builder, "sink"));

    private sealed class CountByThree() : AggregateNode<int, int, int>(
        new AggregateNodeConfiguration<int>(WindowAssigner.Tumbling(TimeSpan.FromDays(36500))))
    {
        public override int GetKey(int item) => item % 3;

        public override int CreateAccumulator() => 0;

        public override int Accumulate(int accumulator, int item) => accumulator + 1;
    }

    private sealed record Left(int Id);

    private sealed record Right(int Id);

    [KeySelector(typeof(Left), nameof(Left.Id))]
    [KeySelector(typeof(Right), nameof(Right.Id))]
    private sealed class SameIdJoin : KeyedJoinNode<int, Left, Right, string>
    {
        public override string CreateOutput(Left left, Right right) => $"{left.Id}+{right.Id}";
    }

    private abstract class PassthroughNode<TIn, TOut> : IStreamTransformNode<TIn, TOut>, IExecutionStrategyProvider
    {
        public IExecutionStrategy DefaultExecutionStrategy => StreamPassthroughExecutionStrategy.Instance;

        public abstract IAsyncEnumerable<TOut> TransformAsync(IAsyncEnumerable<TIn> items, PipelineContext context, CancellationToken cancellationToken);
    }

    private class Expand : PassthroughNode<IEnumerable<int>, int>
    {
        public override async IAsyncEnumerable<int> TransformAsync(IAsyncEnumerable<IEnumerable<int>> items, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var batch in items.WithCancellation(cancellationToken))
            foreach (var item in batch)
                yield return item;
        }
    }

    [TransformCardinality(TransformCardinality.OneToMany)]
    private sealed class DeclaredExpand : Expand;

    private class KeepThirds : PassthroughNode<int, int>
    {
        public override async IAsyncEnumerable<int> TransformAsync(IAsyncEnumerable<int> items, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var item in items.WithCancellation(cancellationToken))
            {
                if (item % 3 == 0)
                    yield return item;
            }
        }
    }

    [TransformCardinality(TransformCardinality.OneToZeroOrOne)]
    private sealed class DeclaredKeepThirds : KeepThirds;

    private sealed class Sum : PassthroughNode<int, int>
    {
        public override async IAsyncEnumerable<int> TransformAsync(IAsyncEnumerable<int> items, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var sum = 0;

            await foreach (var item in items.WithCancellation(cancellationToken))
                sum += item;

            yield return sum;
        }
    }

    private sealed class TakeFirst : PassthroughNode<int, int>
    {
        public override async IAsyncEnumerable<int> TransformAsync(IAsyncEnumerable<int> items, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var item in items.WithCancellation(cancellationToken))
            {
                yield return item;
                yield break;
            }
        }
    }
}
