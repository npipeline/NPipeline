using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.Execution;
using NPipeline.Graph;
using NPipeline.Graph.Validation;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Nodes.Join;

/// <summary>
///     A join knows which input each item came from, so its inputs can have any two types, including the same one.
/// </summary>
public sealed class TypedJoinTests
{
    [Fact]
    public async Task TwoInputsOfTheSameType_AreJoinedByTheSideTheyAreConnectedTo()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var old = b.AddSource(() => new[] { new Price("a", 1), new Price("b", 2) }, "old");
            var current = b.AddSource(() => new[] { new Price("b", 20), new Price("a", 10) }, "current");
            var join = b.AddJoin<PriceChange, Price, Price, string>("join");
            _ = b.Connect(old, join.Left).Connect(current, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("a:1->10", "b:2->20");
    }

    [Fact]
    public async Task OneSource_CanFeedBothInputs()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var employees = b.AddSource(() => new[] { new Employee(1, 0, "Ana"), new Employee(2, 1, "Ben"), new Employee(3, 1, "Cam") }, "employees");
            var join = b.AddJoin<ManagerJoin, Employee, Employee, string>("join");
            _ = b.Connect(employees, join.Left).Connect(employees, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("Ben<Ana", "Cam<Ana");
    }

    [Fact]
    public async Task InputsOfRelatedTypes_AreNotConfused()
    {
        // A VipCustomer is a Customer, so testing the type of each item could not tell the inputs apart.
        var results = await RunAsync<string>((b, sink) =>
        {
            var customers = b.AddSource(() => new Customer[] { new(1, "Ana"), new VipCustomer(2, "Ben", 5) }, "customers");
            var vips = b.AddSource(() => new[] { new VipCustomer(1, "Ana", 9), new VipCustomer(2, "Ben", 7) }, "vips");
            var join = b.AddJoin<CustomerJoin, Customer, VipCustomer, string>("join");
            _ = b.Connect(customers, join.Left).Connect(vips, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("Ana:9", "Ben:7");
    }

    [Fact]
    public async Task ConnectToTheJoin_PicksTheInputOfTheSourcesType()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var vips = b.AddSource(() => new[] { new VipCustomer(1, "Ana", 9) }, "vips");
            var customers = b.AddSource(() => new[] { new Customer(1, "Ana") }, "customers");
            var join = b.AddJoin<CustomerJoin, Customer, VipCustomer, string>("join");
            _ = b.Connect(vips, join).Connect(customers, join).Connect(join, sink);
        });

        results.Should().Equal("Ana:9");
    }

    [Fact]
    public async Task SeveralSources_CanFeedOneInput()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var north = b.AddSource(() => new[] { new Price("a", 1) }, "north");
            var south = b.AddSource(() => new[] { new Price("b", 2) }, "south");
            var current = b.AddSource(() => new[] { new Price("a", 10), new Price("b", 20) }, "current");
            var join = b.AddJoin<PriceChange, Price, Price, string>("join");
            _ = b.Connect(north, join.Left).Connect(south, join.Left).Connect(current, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("a:1->10", "b:2->20");
    }

    [Fact]
    public async Task SourcesOfDifferentSubtypes_CanFeedOneInput()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var regular = b.AddSource(() => new[] { new Customer(1, "Ana") }, "regular");
            var vip = b.AddSource(() => new[] { new VipCustomer(2, "Ben", 1) }, "vip");
            var scores = b.AddSource(() => new[] { new VipCustomer(1, "", 9), new VipCustomer(2, "", 7) }, "scores");
            var join = b.AddJoin<CustomerJoin, Customer, VipCustomer, string>("join");
            _ = b.Connect(regular, join.Left).Connect(vip, join.Left).Connect(scores, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("Ana:9", "Ben:7");
    }

    [Fact]
    public async Task ARoute_CanFeedAJoinInput()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var prices = b.AddSource(() => new[] { new Price("a", 1), new Price("a", 10), new Price("b", 2), new Price("b", 20) }, "prices");
            var route = b.AddRoute<Price>("route");
            var join = b.AddJoin<PriceChange, Price, Price, string>("join");
            _ = b.Connect(prices, route).ConnectWhen(route, join.Left, p => p.Amount < 10).ConnectOtherwise(route, join.Right).Connect(join, sink);
        });

        results.Should().BeEquivalentTo("a:1->10", "b:2->20");
    }

    [Fact]
    public async Task ARoute_CanFeedBothJoinInputsWithConditions()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var prices = b.AddSource(() => new[] { new Price("a", 1), new Price("a", 10), new Price("a", 100) }, "prices");
            var route = b.AddRoute<Price>("route");
            var join = b.AddJoin<PriceChange, Price, Price, string>("join");
            _ = b.Connect(prices, route).ConnectWhen(route, join.Left, p => p.Amount == 1).ConnectWhen(route, join.Right, p => p.Amount == 10);
            _ = b.Connect(join, sink);
        });

        results.Should().Equal("a:1->10");
    }

    [Fact]
    public async Task ACustomJoin_CanReadOneInputToItsEndFirst()
    {
        var results = await RunAsync<string>((b, sink) =>
        {
            var names = b.AddSource(() => Enumerable.Range(0, 5_000), "names");
            var lookup = b.AddSource(() => Enumerable.Range(0, 5_000).Select(static i => new Price(i.ToString(), i * 2)), "lookup");
            var join = b.AddJoin<BuildThenProbeJoin, int, Price, string>("join");
            _ = b.Connect(names, join.Left).Connect(lookup, join.Right).Connect(join, sink);
        });

        results.Should().HaveCount(5_000);
        results[4_999].Should().Be("4999=9998");
    }

    [Fact]
    public async Task ACustomJoin_ReadingOneInputFirst_DoesNotHangBelowAFanOut()
    {
        // The source feeds both inputs, and the join reads nothing from the left until the right ends.
        var results = await RunAsync<string>((b, sink) =>
        {
            var numbers = b.AddSource(() => Enumerable.Range(0, 20_000), "numbers");
            var prices = b.AddTransform<int, Price>((int i) => new Price(i.ToString(), i * 2), "prices");
            var join = b.AddJoin<BuildThenProbeJoin, int, Price, string>("join");
            _ = b.Connect(numbers, join.Left).Connect(numbers, prices).Connect(prices, join.Right).Connect(join, sink);
        });

        results.Should().HaveCount(20_000);
    }

    [Fact]
    public async Task JoinAsync_RunsAKeyedJoinWithoutAPipeline()
    {
        var results = await new PriceChange()
            .JoinAsync(new[] { new Price("a", 1) }.ToAsyncEnumerable(), new[] { new Price("a", 2) }.ToAsyncEnumerable(),
                PipelineContext.CreateDefault(), CancellationToken.None)
            .ToListAsync();

        results.Should().Equal("a:1->2");
    }

    [Fact]
    public async Task Interleave_TagsEachItemWithItsInput()
    {
        var items = await JoinInput.Interleave(new[] { 1, 2 }.ToAsyncEnumerable(), new[] { 3 }.ToAsyncEnumerable()).ToListAsync();

        items.Where(i => i.Side == JoinInputSide.Left).Select(i => i.Left).Should().Equal(1, 2);
        items.Where(i => i.Side == JoinInputSide.Right).Select(i => i.Right).Should().Equal(3);
    }

    [Fact]
    public async Task SeveralKeysForTheSameType_MustNameTheirSide()
    {
        var run = () => RunAsync<string>((b, sink) =>
        {
            var source = b.AddSource(() => new[] { new Employee(1, 0, "Ana") }, "employees");
            var join = b.AddJoin<AmbiguousKeyJoin, Employee, Employee, string>("join");
            _ = b.Connect(source, join.Left).Connect(source, join.Right).Connect(join, sink);
        });

        (await run.Should().ThrowAsync<Exception>()).Which.ToString().Should().Contain("NP0411").And.Contain("KeySelector(JoinInputSide.Left, ...)");
    }

    [Fact]
    public void AnEdgeWithoutASide_IntoTwoInputsOfTheSameType_FailsValidation()
    {
        var builder = new PipelineBuilder();
        var source = builder.AddSource(() => new[] { new Price("a", 1) }, "source");
        var join = builder.AddJoin<PriceChange, Price, Price, string>("join");
        var sink = builder.AddSink<string>((string _) => { }, "sink");
        _ = builder.Connect(source, join.Left).Connect(source, join.Right).Connect(join, sink);
        var graph = builder.Build().Graph;

        var result = PipelineGraphValidator.Validate(graph with { Edges = [.. graph.Edges.Select(e => e with { JoinSide = null })] });

        result.IsValid.Should().BeFalse();
        result.Errors.Should().Contain(e => e.Contains("NP0430") && e.Contains("join.Left"));
    }

    [Fact]
    public void BothEdgesIntoOneInput_ReportTheOtherAsMissing()
    {
        var builder = new PipelineBuilder();
        var source = builder.AddSource(() => new[] { new Price("a", 1) }, "source");
        var other = builder.AddSource(() => new[] { new Price("a", 1) }, "other");
        var join = builder.AddJoin<PriceChange, Price, Price, string>("join");
        var sink = builder.AddSink<string>((string _) => { }, "sink");
        _ = builder.Connect(source, join.Left).Connect(other, join.Left).Connect(join, sink);

        builder.Invoking(b => b.Build()).Should().Throw<PipelineValidationException>().WithMessage("*missing its right input*");
    }

    [Fact]
    public async Task AnInstanceWithOtherTypes_IsReportedByName()
    {
        var run = () => RunAsync<string>((b, sink) =>
        {
            var left = b.AddSource(() => new[] { new Price("a", 1) }, "left");
            var right = b.AddSource(() => new[] { new Price("a", 1) }, "right");
            var join = b.AddJoin<PriceChange, Price, Price, string>("join");
            _ = b.AddPreconfiguredNodeInstance(join.Id, new ManagerJoin());
            _ = b.Connect(left, join.Left).Connect(right, join.Right).Connect(join, sink);
        });

        (await run.Should().ThrowAsync<Exception>()).Which.ToString().Should()
            .Contain("NP0431").And.Contain("ManagerJoin").And.Contain("IJoinNode<Price, Price, String>");
    }

    private static async Task<List<TOut>> RunAsync<TOut>(Action<PipelineBuilder, SinkNodeHandle<TOut>> define)
    {
        var sink = new CollectingSink<TOut>();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));

        await BehaviorPipeline.RunAsync(b =>
        {
            var handle = b.AddSink<CollectingSink<TOut>, TOut>("sink");
            _ = b.AddPreconfiguredNodeInstance(handle.Id, sink);
            define(b, handle);
        }, cancellationToken: cts.Token);

        return [.. sink.Items];
    }

    public sealed record Price(string Sku, int Amount);

    public sealed record Employee(int Id, int ManagerId, string Name);

    public record Customer(int Id, string Name);

    public sealed record VipCustomer(int Id, string Name, int Score) : Customer(Id, Name);

    [KeySelector(typeof(Price), nameof(Price.Sku))]
    private sealed class PriceChange : KeyedJoinNode<string, Price, Price, string>
    {
        public override string CreateOutput(Price item1, Price item2) => $"{item1.Sku}:{item1.Amount}->{item2.Amount}";
    }

    [KeySelector(JoinInputSide.Left, nameof(Employee.ManagerId))]
    [KeySelector(JoinInputSide.Right, nameof(Employee.Id))]
    private sealed class ManagerJoin : KeyedJoinNode<int, Employee, Employee, string>
    {
        public override string CreateOutput(Employee item1, Employee item2) => $"{item1.Name}<{item2.Name}";
    }

    [KeySelector(typeof(Employee), nameof(Employee.ManagerId))]
    [KeySelector(typeof(Employee), nameof(Employee.Id))]
    private sealed class AmbiguousKeyJoin : KeyedJoinNode<int, Employee, Employee, string>
    {
        public override string CreateOutput(Employee item1, Employee item2) => "";
    }

    [KeySelector(typeof(Customer), nameof(Customer.Id))]
    [KeySelector(typeof(VipCustomer), nameof(VipCustomer.Id))]
    private sealed class CustomerJoin : KeyedJoinNode<int, Customer, VipCustomer, string>
    {
        public override string CreateOutput(Customer item1, VipCustomer item2) => $"{item1.Name}:{item2.Score}";
    }

    private sealed class BuildThenProbeJoin : IJoinNode<int, Price, string>
    {
        public async IAsyncEnumerable<string> JoinAsync(IAsyncEnumerable<int> left, IAsyncEnumerable<Price> right, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var prices = new Dictionary<string, int>();

            await foreach (var price in right.WithCancellation(cancellationToken))
                prices[price.Sku] = price.Amount;

            await foreach (var id in left.WithCancellation(cancellationToken))
                yield return $"{id}={prices[id.ToString()]}";
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
