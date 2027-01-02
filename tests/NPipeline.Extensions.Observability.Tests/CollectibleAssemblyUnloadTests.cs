using System.Text.Json;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Lineage.DependencyInjection;
using NPipeline.Nodes;
using NPipeline.Observability.DependencyInjection;
using NPipeline.Pipeline;
using NPipeline.Sampling;
using NPipeline.Tests.Common;

namespace NPipeline.Extensions.Observability.Tests;

/// <summary>
///     Running a pipeline with the container, observability and lineage must not keep a collectible (plugin) assembly
///     loaded.
/// </summary>
[Collection(ForcedCollectionGroup.Name)]
public class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task Assembly_UnloadsAfterRunningAPipeline(bool observability, bool lineage)
    {
        Assert.True(await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RunAsync), observability, lineage));
    }

    public static class Plugin
    {
        public static async Task RunAsync(bool observability, bool lineage)
        {
            var services = new ServiceCollection().AddNPipeline();

            if (observability)
                _ = services.AddNPipelineObservability(new ObservabilityExtensionOptions { AutoObserveAllNodes = true });

            if (lineage)
                _ = services.AddNPipelineLineage();

            await using var provider = services.BuildServiceProvider();

            Assert.Null(await RunOnceAsync<ItemTransform>(provider, lineage).ConfigureAwait(false));

            // With lineage, the item that fails the run is also serialized as an error sample.
            var sample = await RunOnceAsync<FailingTransform>(provider, lineage).ConfigureAwait(false);
            Assert.Equal(lineage, sample is JsonElement);
        }

        private static async Task<object?> RunOnceAsync<TTransform>(IServiceProvider provider, bool lineage)
            where TTransform : ITransformNode<Item, Item>
        {
            await using var scope = provider.CreateAsyncScope();
            await using var context = scope.ServiceProvider.CreatePipelineContext();
            var recorder = new SampleRecorder();
            context.Properties[PipelineContextKeys.SampleRecorder] = recorder;

            var run = scope.ServiceProvider.GetRequiredService<IPipelineRunner>().RunAsync(new Definition<TTransform>(lineage), context);

            if (typeof(TTransform) == typeof(FailingTransform))
                _ = await Assert.ThrowsAnyAsync<Exception>(() => run).ConfigureAwait(false);
            else
                await run.ConfigureAwait(false);

            return recorder.RecordedError;
        }
    }

    public sealed record Item(int Key);

    private sealed class Definition<TTransform>(bool lineage) : IPipelineDefinition
        where TTransform : ITransformNode<Item, Item>
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            if (lineage)
                _ = builder.EnableItemLevelLineage();

            var source = builder.AddSource<ItemSource, Item>("source");
            var join = builder.AddSelfJoin(source, builder.AddSource<ItemSource, Item>("right"), "join", (Item x, Item _) => x, (Item x) => x.Key);
            var transform = builder.AddTransform<TTransform, Item, Item>("transform");

            _ = builder.Connect(join, transform)
                .Connect(transform, builder.AddSink<ItemSink, Item>("sink1"))
                .Connect(transform, builder.AddSink<ItemSink, Item>("sink2"));
        }
    }

    public sealed class ItemSource : SourceNode<Item>
    {
        public override IDataStream<Item> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<Item>([new Item(1), new Item(2)], "items");
    }

    public sealed class ItemTransform : TransformNode<Item, Item>
    {
        public override ValueTask<Item> TransformAsync(Item item, PipelineContext context, CancellationToken cancellationToken) =>
            ValueTask.FromResult(item);
    }

    public sealed class FailingTransform : TransformNode<Item, Item>
    {
        public override ValueTask<Item> TransformAsync(Item item, PipelineContext context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("failed");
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

    private sealed class SampleRecorder : IPipelineSampleRecorder
    {
        public object? RecordedError { get; private set; }

        public void RecordSample(string nodeId, string direction, Guid correlationId, int[]? ancestryInputIndices, object? serializedRecord,
            DateTimeOffset timestamp, string? pipelineName = null, Guid? runId = null, SampleOutcome outcome = SampleOutcome.Success, int retryCount = 0)
        {
        }

        public void RecordError(string nodeId, string originNodeId, Guid correlationId, int[]? ancestryInputIndices, object? serializedRecord,
            string errorMessage, string? exceptionType, string? stackTrace, int retryCount = 0, string? pipelineName = null, Guid? runId = null,
            DateTimeOffset timestamp = default)
            => RecordedError = serializedRecord;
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
