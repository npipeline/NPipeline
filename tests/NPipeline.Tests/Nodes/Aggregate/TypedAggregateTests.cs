using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.Windowing;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Nodes.Aggregate;

public sealed class TypedAggregateTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public async Task GetResult_ReceivesTheKeyAndTheWindowOfEachGroup()
    {
        var sales = new[]
        {
            new Sale("a", 1, Start), new Sale("b", 2, Start.AddSeconds(30)), new Sale("a", 4, Start.AddSeconds(59)),
            new Sale("a", 8, Start.AddMinutes(1)),
        };

        var results = await new SalesPerMinute().AggregateAsync(sales.ToAsyncEnumerable(), PipelineContext.CreateDefault(), CancellationToken.None)
            .ToListAsync();

        results.Should().BeEquivalentTo(
        [
            new SalesTotal("a", Start, Start.AddMinutes(1), 5),
            new SalesTotal("b", Start, Start.AddMinutes(1), 2),
            new SalesTotal("a", Start.AddMinutes(1), Start.AddMinutes(2), 8),
        ]);
    }

    [Fact]
    public async Task ACustomAggregate_ReceivesTypedItemsAndTheContext_AndCanYieldSeveralResults()
    {
        var sink = new CollectingSink<string>();
        string? runId = null;

        await BehaviorPipeline.RunAsync(b =>
        {
            var source = b.AddSource(() => Enumerable.Range(1, 5), "source");
            var aggregate = b.AddAggregate<MinMax, int, string>("aggregate");
            var k = b.AddSink<CollectingSink<string>, string>("sink");
            _ = b.AddPreconfiguredNodeInstance(aggregate.Id, new MinMax(id => runId = id)).AddPreconfiguredNodeInstance(k.Id, sink);
            _ = b.Connect(source, aggregate).Connect(aggregate, k);
        });

        sink.Items.Should().Equal("min 1", "max 5");
        runId.Should().NotBeNullOrEmpty();
    }

    private sealed record Sale(string Sku, int Amount, DateTimeOffset At);

    private sealed record SalesTotal(string Sku, DateTimeOffset From, DateTimeOffset To, int Amount);

    private sealed class SalesPerMinute() : AdvancedAggregateNode<Sale, string, int, SalesTotal>(
        new AggregateNodeConfiguration<Sale>(WindowAssigner.Tumbling(TimeSpan.FromMinutes(1)), static sale => sale.At))
    {
        public override string GetKey(Sale item) => item.Sku;

        public override int CreateAccumulator() => 0;

        public override int Accumulate(int accumulator, Sale item) => accumulator + item.Amount;

        public override SalesTotal GetResult(string key, IWindow window, int accumulator) => new(key, window.Start, window.End, accumulator);
    }

    private sealed class MinMax(Action<string> onContext) : IAggregateNode<int, string>
    {
        public async IAsyncEnumerable<string> AggregateAsync(IAsyncEnumerable<int> input, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            onContext(context.RunIdentity.RunId.ToString());
            var (min, max) = (int.MaxValue, int.MinValue);

            await foreach (var item in input.WithCancellation(cancellationToken))
                (min, max) = (Math.Min(min, item), Math.Max(max, item));

            yield return $"min {min}";
            yield return $"max {max}";
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
