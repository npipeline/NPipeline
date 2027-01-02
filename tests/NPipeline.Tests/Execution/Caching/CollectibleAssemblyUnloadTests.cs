using System.Runtime.CompilerServices;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Attributes;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.DataFlow.Windowing;
using NPipeline.Execution;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Extensions.Parallelism;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Tests.Execution.Caching;

/// <summary>
///     Running a pipeline must not keep a collectible (plugin) assembly loaded.
/// </summary>
[Collection(ForcedCollectionGroup.Name)]
public class CollectibleAssemblyUnloadTests
{
    public static TheoryData<string> Shapes =>
        ["load only", "linear", "fan-out", "self-join", "keyed join", "inherited key join", "custom merge", "aggregate", "batch", "parallel", "route", "lambdas"];

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task Assembly_UnloadsAfterRunningAPipeline(string shape)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunAsync), shape, null);

        unloaded.Should().BeTrue();
    }

    [Theory]
    [MemberData(nameof(Shapes))]
    public async Task Assembly_UnloadsAfterRunningAPipelineThroughTheContainer(string shape)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunInContainerAsync), shape);

        unloaded.Should().BeTrue();
    }

    [Fact]
    public async Task Assembly_UnloadsWhileTheHostKeepsTheFactoryThatCachedItsGraph()
    {
        var factory = new PipelineFactory();

        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunCacheableAsync), factory);

        unloaded.Should().BeTrue();
        GC.KeepAlive(factory);
    }

    [Fact]
    public async Task Assembly_UnloadsWhileTheHostKeepsTheRunner()
    {
        var runner = PipelineRunner.Create();

        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunAsync), "linear", runner);

        unloaded.Should().BeTrue();
        GC.KeepAlive(runner);
    }

    public static class Plugin
    {
        public static async Task RunAsync(string shape, IPipelineRunner? runner)
        {
            if (shape == "load only")
                return;

            await using var context = new PipelineContext();
            await (runner ?? PipelineRunner.Create()).RunAsync(new ShapeDefinition(shape), context).ConfigureAwait(false);
        }

        public static async Task RunInContainerAsync(string shape)
        {
            await using var provider = new ServiceCollection()
                .AddNPipeline()
                .AddTransient<ItemSink>()
                .BuildServiceProvider();

            await using var scope = provider.CreateAsyncScope();
            await RunAsync(shape, scope.ServiceProvider.GetRequiredService<IPipelineRunner>()).ConfigureAwait(false);
        }

        public static async Task RunCacheableAsync(PipelineFactory factory)
        {
            var runner = new PipelineRunnerBuilder().WithPipelineFactory(factory).Build();

            for (var i = 0; i < 2; i++)
            {
                await using var context = new PipelineContext();
                await runner.RunAsync<CacheableDefinition>(context).ConfigureAwait(false);
            }
        }
    }

    public sealed record Item(int Key);

    public sealed record Other(int Key);

    /// <summary>A plugin's type whose properties belong to a type that the host shares with it.</summary>
    public sealed class Derived : SharedRecord;

    private sealed class ShapeDefinition(string shape) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddSource<ItemSource, Item>("source");

            switch (shape)
            {
                case "linear":
                {
                    var transform = builder.AddTransform<ItemTransform, Item, Item>("transform");
                    _ = builder.Connect(source, transform).Connect(transform, Sink("sink"));
                    break;
                }

                case "fan-out":
                    _ = builder.Connect(source, Sink("sink1")).Connect(source, Sink("sink2"));
                    break;

                case "self-join":
                {
                    var join = builder.AddSelfJoin(source, builder.AddSource<ItemSource, Item>("right"), "join", (Item x, Item _) => x, (Item x) => x.Key);
                    _ = builder.Connect(join, Sink("sink"));
                    break;
                }

                case "keyed join":
                {
                    var join = builder.AddJoin<ItemJoin, Item, Other, Item>("join");

                    _ = builder.Connect(source, join)
                        .Connect(builder.AddSource<OtherSource, Other>("other"), join)
                        .Connect(join, Sink("sink"));

                    break;
                }

                case "inherited key join":
                {
                    var join = builder.AddJoin<DerivedJoin, Item, Derived, Derived>("join");

                    _ = builder.Connect(source, join)
                        .Connect(builder.AddSource<DerivedSource, Derived>("derived"), join)
                        .Connect(join, builder.AddSink<Derived>(_ => { }, "sink"));

                    break;
                }

                case "custom merge":
                {
                    var merge = builder.AddTransform<ItemMerge, Item, Item>("merge");

                    _ = builder.Connect(source, merge)
                        .Connect(builder.AddSource<ItemSource, Item>("second"), merge)
                        .Connect(merge, Sink("sink"));

                    break;
                }

                case "aggregate":
                {
                    var aggregate = builder.AddAggregate<ItemAggregate, Item, int, Item>("aggregate");
                    _ = builder.Connect(source, aggregate).Connect(aggregate, Sink("sink"));
                    break;
                }

                case "batch":
                {
                    var batch = builder.AddBatcher<Item>("batch", 2, TimeSpan.FromSeconds(1));
                    var unbatch = builder.AddReadOnlyCollectionUnbatcher<Item>("unbatch");
                    _ = builder.Connect(source, batch).Connect(batch, unbatch).Connect(unbatch, Sink("sink"));
                    break;
                }

                case "parallel":
                {
                    var transform = builder.AddTransform<ItemTransform, Item, Item>("transform").RunParallel(builder);
                    _ = builder.Connect(source, transform).Connect(transform, Sink("sink"));
                    break;
                }

                case "route":
                {
                    var route = builder.AddRoute<Item>("route");
                    var sink = Sink("sink");
                    var rest = Sink("rest");
                    _ = builder.Connect(source, route).ConnectWhen(route, sink, item => item.Key == 1).ConnectOtherwise(route, rest);
                    break;
                }

                case "lambdas":
                {
                    var transform = builder.AddTransform<Item, Other>(item => new Other(item.Key), "transform");
                    _ = builder.Connect(source, transform).Connect(transform, builder.AddSink<Other>(_ => { }, "sink"));
                    break;
                }

                default:
                    throw new InvalidOperationException($"Unknown shape '{shape}'.");
            }

            SinkNodeHandle<Item> Sink(string name) => builder.AddSink<ItemSink, Item>(name);
        }
    }

    [CacheableGraph]
    public sealed class CacheableDefinition : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) =>
            _ = builder.Connect(builder.AddSource<ItemSource, Item>("source"), builder.AddSink<ItemSink, Item>("sink"));
    }

    public sealed class ItemSource : SourceNode<Item>
    {
        public override IDataStream<Item> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<Item>([new Item(1), new Item(2)], "items");
    }

    public sealed class OtherSource : SourceNode<Other>
    {
        public override IDataStream<Other> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<Other>([new Other(1), new Other(2)], "others");
    }

    public sealed class DerivedSource : SourceNode<Derived>
    {
        public override IDataStream<Derived> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<Derived>([new Derived { Id = 1 }, new Derived { Id = 2 }], "derived");
    }

    public sealed class ItemTransform : TransformNode<Item, Item>
    {
        public override ValueTask<Item> TransformAsync(Item item, PipelineContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(item);
    }

    public sealed class ItemSink : SinkNode<Item>
    {
        public override async Task ConsumeAsync(IDataStream<Item> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }

    public sealed class ItemMerge : TransformNode<Item, Item>, ICustomMergeNode<Item>
    {
        public Task<IDataStream<Item>> MergeAsync(IEnumerable<IDataStream> pipes, CancellationToken cancellationToken) =>
            Task.FromResult<IDataStream<Item>>(new DataStream<Item>(Read(pipes.Cast<IDataStream<Item>>(), cancellationToken), "merged"));

        public override ValueTask<Item> TransformAsync(Item item, PipelineContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(item);

        private static async IAsyncEnumerable<Item> Read(IEnumerable<IDataStream<Item>> pipes, [EnumeratorCancellation] CancellationToken ct)
        {
            foreach (var pipe in pipes)
            {
                await foreach (var item in pipe.WithCancellation(ct))
                    yield return item;
            }
        }
    }

    public sealed class ItemAggregate() : AggregateNode<Item, int, Item>(new AggregateNodeConfiguration<Item>(
        WindowAssigner.Tumbling(TimeSpan.FromMinutes(1))))
    {
        public override int GetKey(Item item) => item.Key;

        public override Item CreateAccumulator() => new(0);

        public override Item Accumulate(Item accumulator, Item item) => item;
    }

    [KeySelector(typeof(Item), nameof(Item.Key))]
    [KeySelector(typeof(Other), nameof(Other.Key))]
    public sealed class ItemJoin : KeyedJoinNode<int, Item, Other, Item>
    {
        public override Item CreateOutput(Item item1, Other item2) => item1;
    }

    [KeySelector(typeof(Item), nameof(Item.Key))]
    [KeySelector(typeof(Derived), nameof(Derived.Id))]
    public sealed class DerivedJoin : KeyedJoinNode<int, Item, Derived, Derived>
    {
        public override Derived CreateOutput(Item item1, Derived item2) => item2;
    }
}

/// <summary>
///     Groups tests that force garbage collections. Parallelization is disabled because other tests measure process memory.
/// </summary>
[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class ForcedCollectionGroup
{
    public const string Name = "ForcedGarbageCollections";
}
