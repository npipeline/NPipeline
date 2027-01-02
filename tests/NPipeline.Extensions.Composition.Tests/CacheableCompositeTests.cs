using System.Collections.Concurrent;
using AwesomeAssertions;
using NPipeline.Attributes;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Common;
using Xunit;

namespace NPipeline.Extensions.Composition.Tests;

/// <summary>
///     A composite holds no per-run state in its parent's graph, so a parent marked <see cref="CacheableGraphAttribute" />
///     is built once like any other.
/// </summary>
public sealed class CacheableCompositeTests
{
    private const string LogKey = "log";

    [Fact]
    public async Task ParentWithAComposite_IsDefinedOnce()
    {
        var runner = PipelineRunner.Create();
        ParentDefinition.Defined = 0;

        (await RunAsync<ParentDefinition>(runner)).Should().Equal(2, 4, 6);
        (await RunAsync<ParentDefinition>(runner)).Should().Equal([2, 4, 6], "reusing the graph must not change what a run does");

        ParentDefinition.Defined.Should().Be(1);
    }

    [Fact]
    public async Task ParentWithAComposite_GetsANodeOfItsOwnOnEveryRun()
    {
        var factory = new PipelineFactory();

        await using var first = new PipelineContext();
        await using var second = new PipelineContext();

        var graph = factory.Create<ParentDefinition>(first).Graph;
        factory.Create<ParentDefinition>(second).Graph.Should().BeSameAs(graph);

        var service = new NPipeline.Execution.Services.NodeInstantiationService();
        var nodeFactory = new NPipeline.Execution.Factories.DefaultNodeFactory();
        var one = service.InstantiateNodes(graph, nodeFactory, new OwnedNodeInstances())["composite"];
        var two = service.InstantiateNodes(graph, nodeFactory, new OwnedNodeInstances())["composite"];

        one.Should().BeOfType<CompositeTransformNode<int, int, ChildDefinition>>();
        two.Should().NotBeSameAs(one, "a run disposes its nodes when it ends");
    }

    [Fact]
    public async Task CacheableChild_IsDefinedOnceAcrossRunsOfACacheableParent()
    {
        var runner = PipelineRunner.Create();
        ChildDefinition.Defined = 0;

        _ = await RunAsync<ParentDefinition>(runner);
        _ = await RunAsync<ParentDefinition>(runner);

        ChildDefinition.Defined.Should().Be(2, "once to attach the child's graph to the parent's, and once to run it");
    }

    [Fact]
    public async Task ParentThatGivesItsCompositeAServiceProvider_IsNotCached()
    {
        var runner = PipelineRunner.Create();
        ParentWithProviderDefinition.Defined = 0;

        (await RunAsync<ParentWithProviderDefinition>(runner)).Should().Equal(2, 4, 6);
        (await RunAsync<ParentWithProviderDefinition>(runner)).Should().Equal(2, 4, 6);

        ParentWithProviderDefinition.Defined.Should().Be(2, "the provider can be a scope that ends with the run that supplied it");
    }

    [Fact]
    public async Task InstanceSuppliedByTheContext_ReplacesTheComposite()
    {
        await using var context = new PipelineContext();
        context.Items[LogKey] = new ConcurrentQueue<int>();
        context.NodeEnvironment.PreconfiguredNodeInstances["composite"] = new Negate();

        await PipelineRunner.Create().RunAsync<ParentDefinition>(context);

        Log(context).Should().Equal(-1, -2, -3);
    }

    [Fact]
    public async Task CachedParent_DoesNotKeepAPluginAssemblyLoaded()
    {
        var runner = PipelineRunner.Create();

        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunTwiceAsync), runner);

        unloaded.Should().BeTrue();
        GC.KeepAlive(runner);
    }

    private static async Task<int[]> RunAsync<TDefinition>(IPipelineRunner runner) where TDefinition : IPipelineDefinition, new()
    {
        await using var context = new PipelineContext();
        context.Items[LogKey] = new ConcurrentQueue<int>();
        await runner.RunAsync<TDefinition>(context);
        return [.. Log(context)];
    }

    private static ConcurrentQueue<int> Log(PipelineContext context) => (ConcurrentQueue<int>)context.Items[LogKey];

    public static class Plugin
    {
        public static async Task RunTwiceAsync(IPipelineRunner runner)
        {
            _ = await RunAsync<ParentDefinition>(runner).ConfigureAwait(false);
            _ = await RunAsync<ParentDefinition>(runner).ConfigureAwait(false);
            ParentDefinition.Defined.Should().Be(1);
        }
    }

    [CacheableGraph]
    public sealed class ParentDefinition : IPipelineDefinition
    {
        public static int Defined { get; set; }

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            Defined++;
            var source = builder.AddSource<Source, int>("source");
            var composite = builder.AddComposite<int, int, ChildDefinition>("composite");
            _ = builder.Connect(source, composite).Connect(composite, builder.AddSink<Sink, int>("sink"));
        }
    }

    [CacheableGraph]
    public sealed class ParentWithProviderDefinition : IPipelineDefinition
    {
        public static int Defined { get; set; }

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            Defined++;
            var source = builder.AddSource<Source, int>("source");
            var composite = builder.AddComposite<int, int, ChildDefinition>("composite", serviceProvider: new EmptyProvider(),
                fallbackToParameterlessWhenServiceMissing: true);
            _ = builder.Connect(source, composite).Connect(composite, builder.AddSink<Sink, int>("sink"));
        }
    }

    [CacheableGraph]
    public sealed class ChildDefinition : IPipelineDefinition
    {
        public static int Defined { get; set; }

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            Defined++;
            var input = builder.AddCompositeInput<int>();
            var twice = builder.AddTransform<Twice, int, int>("double");
            _ = builder.Connect(input, twice).Connect(twice, builder.AddCompositeOutput<int>());
        }
    }

    private sealed class EmptyProvider : IServiceProvider
    {
        public object? GetService(Type serviceType) => null;
    }

    public sealed class Source : SourceNode<int>
    {
        public override NPipeline.DataFlow.IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<int>([1, 2, 3], "source");
    }

    public sealed class Twice : TransformNode<int, int>
    {
        public override ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken) => new(item * 2);
    }

    public sealed class Negate : TransformNode<int, int>
    {
        public override ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken) => new(-item);
    }

    public sealed class Sink : SinkNode<int>
    {
        public override async Task ConsumeAsync(NPipeline.DataFlow.IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var item in input.WithCancellation(cancellationToken))
                Log(context).Enqueue(item);
        }
    }
}
