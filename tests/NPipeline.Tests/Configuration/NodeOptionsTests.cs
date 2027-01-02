using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.DataFlow.Branching;
using NPipeline.DataFlow.Routing;
using NPipeline.Execution;
using NPipeline.Graph;
using NPipeline.Graph.Validation;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Configuration;

public sealed class NodeOptionsTests
{
    [Fact]
    public void Get_ReturnsTheNodesOwnOptions_ElseThePipelinesDefault()
    {
        var options = NodeOptionsCollection.Empty
            .WithDefault(new MergeOptions(10))
            .With("own", new MergeOptions(20));

        options.Get<MergeOptions>("own")!.Capacity.Should().Be(20);
        options.Get<MergeOptions>("other")!.Capacity.Should().Be(10);
        options.GetOwn<MergeOptions>("other").Should().BeNull();
        options.GetDefault<MergeOptions>()!.Capacity.Should().Be(10);
        options.Get<BranchOptions>("own").Should().BeNull();
    }

    [Fact]
    public void With_ReplacesOnlyOptionsOfTheSameType_AndLeavesTheOriginalAlone()
    {
        var original = NodeOptionsCollection.Empty.With("n", new MergeOptions(1)).With("n", new BranchOptions(2));
        var changed = original.With("n", new MergeOptions(3));

        changed.Get<MergeOptions>("n")!.Capacity.Should().Be(3);
        changed.Get<BranchOptions>("n")!.PerSubscriberBufferCapacity.Should().Be(2);
        changed.GetAllOwn("n").Should().HaveCount(2);
        original.Get<MergeOptions>("n")!.Capacity.Should().Be(1);
    }

    [Fact]
    public void GetOwn_FindsOptionsByAnInterfaceTheyImplement()
    {
        var route = new RouteOptions<int>();

        NodeOptionsCollection.Empty.With("n", route).GetOwn<IRouteOptions>("n").Should().BeSameAs(route);
    }

    [Fact]
    public void Replace_SwapsOptionsForOnesOfAnotherType()
    {
        var route = new RouteOptions<int>();
        var adapted = new RouteOptions<string>();

        var options = NodeOptionsCollection.Empty.With("n", route).Replace("n", route, adapted);

        options.GetAllOwn("n").Should().ContainSingle().Which.Should().BeSameAs(adapted);
    }

    [Fact]
    public void SetNodeOptions_ForANodeThatIsNotInTheBuilder_FailsWhereItIsSet()
    {
        var builder = new PipelineBuilder();
        _ = builder.AddSource<int>(() => [1], "source");

        builder.Invoking(b => b.SetNodeOptions("sorce", new MergeOptions(1))).Should().Throw<InvalidOperationException>().WithMessage("*sorce*");
        builder.Invoking(b => b.WithBranchOptions("sorce", new BranchOptions(1))).Should().Throw<InvalidOperationException>().WithMessage("*sorce*");
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    public void Capacities_MustBePositive(int capacity)
    {
        FluentActions.Invoking(() => new MergeOptions(capacity)).Should().Throw<ArgumentOutOfRangeException>();
        FluentActions.Invoking(() => new BranchOptions(capacity)).Should().Throw<ArgumentOutOfRangeException>();
        FluentActions.Invoking(() => new BranchOptions() with { PerSubscriberBufferCapacity = capacity }).Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public async Task ANode_ReadsItsOwnTypeOfOptionsWhileItRuns()
    {
        var sink = new CollectingSink<string>();

        await BehaviorPipeline.RunAsync(b =>
        {
            var s = b.AddSource<int>(() => [1], "source");
            var own = b.AddTransform<GreetingNode, int, string>("own");
            var other = b.AddTransform<GreetingNode, int, string>("other");
            var k = b.AddSink<CollectingSink<string>, string>("sink");

            _ = b.AddPreconfiguredNodeInstance(k.Id, sink)
                .SetNodeOptions(own, new GreetingOptions("hi"))
                .SetDefaultNodeOptions(new GreetingOptions("hello"))
                .Connect(s, own).Connect(s, other).Connect(own, k).Connect(other, k);
        });

        sink.Items.Should().BeEquivalentTo("hi", "hello");
    }

    [Fact]
    public void Options_ReportTheirOwnProblemsWhenThePipelineIsValidated()
    {
        var builder = new PipelineBuilder();
        var s = builder.AddSource<int>(() => [1], "source");
        var t = builder.AddTransform<GreetingNode, int, string>("greet");
        _ = builder.SetNodeOptions(t, new GreetingOptions("")).Connect(s, t).Connect(t, builder.AddSink<CollectingSink<string>, string>("sink"));

        builder.Validate().Issues.Should().Contain(new ValidationIssue(ValidationSeverity.Warning, "Node 'greet' has an empty greeting.", "Greeting"));
    }

    private sealed record GreetingOptions(string Greeting) : INodeOptions
    {
        public IEnumerable<ValidationIssue> Validate(NodeDefinition node)
        {
            if (Greeting.Length == 0)
                yield return new ValidationIssue(ValidationSeverity.Warning, $"Node '{node.Name}' has an empty greeting.", "Greeting");
        }
    }

    private sealed class GreetingNode : TransformNode<int, string>
    {
        public override ValueTask<string> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            var environment = context.NodeEnvironment;
            return ValueTask.FromResult(environment.NodeOptions.Get<GreetingOptions>(environment.GetNodeId(this))!.Greeting);
        }
    }
}
