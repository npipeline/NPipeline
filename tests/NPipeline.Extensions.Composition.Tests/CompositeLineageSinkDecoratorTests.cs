using System.Collections.Concurrent;
using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.Execution;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Pipeline;
using Xunit;

namespace NPipeline.Extensions.Composition.Tests;

/// <summary>
///     Lineage records from nested sub-pipelines, when the caller decorates the lineage sink.
/// </summary>
public sealed class CompositeLineageSinkDecoratorTests
{
    private const int ItemCount = 2;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RecordsFromSubPipelines_PassThroughTheDecoratorOnce(bool withCollector)
    {
        var sink = new RecordingSink();
        var decorator = new RecordingDecorator();
        await using var context = CreateContext(withCollector);
        context.Properties[PipelineContextKeys.LineageSinkDecorator] = decorator.Hook;

        await RunAsync(new Outer(sink), context);

        sink.Records.Should().Contain(r => r.NodeId.EndsWith("leaf-transform", StringComparison.Ordinal));
        decorator.Forwarded.Should().OnlyHaveUniqueItems().And.HaveSameCount(sink.Records);
        decorator.Decorations.Should().Be(1, "each sub-pipeline inherits the decorated sink");
    }

    [Fact]
    public async Task ASubPipelineWithItsOwnSink_StillHasThatSinkDecorated()
    {
        var sink = new RecordingSink();
        var leafSink = new RecordingSink();
        var decorator = new RecordingDecorator();
        await using var context = CreateContext(false);
        context.Properties[PipelineContextKeys.LineageSinkDecorator] = decorator.Hook;
        context.Items[Leaf.OwnSinkKey] = leafSink;

        await RunAsync(new Outer(sink), context);

        leafSink.Records.Should().NotBeEmpty();
        decorator.Forwarded.Should().OnlyHaveUniqueItems().And.HaveCount(sink.Records.Count + leafSink.Records.Count);
        decorator.Decorations.Should().Be(1 + ItemCount, "the leaf's own sink isn't the one it would inherit");
    }

    [Fact]
    public async Task ADifferentDecoratorOnASubPipeline_IsAppliedToTheInheritedSinkOnce()
    {
        var sink = new RecordingSink();
        var outer = new RecordingDecorator();
        var nested = new RecordingDecorator();
        await using var context = CreateContext(false);
        context.Properties[PipelineContextKeys.LineageSinkDecorator] = outer.Hook;

        // Runs for the middle pipeline and for the leaf, whose inherited sink this decorator already wraps.
        context.Properties[PipelineContextKeys.SubPipelineContextInitializer] = new Action<PipelineContext, PipelineContext>((_, child) =>
            child.Properties[PipelineContextKeys.LineageSinkDecorator] = nested.Hook);

        await RunAsync(new Outer(sink), context);

        outer.Forwarded.Should().OnlyHaveUniqueItems().And.HaveSameCount(sink.Records);
        nested.Forwarded.Should().OnlyHaveUniqueItems().And.Contain(r => r.NodeId.EndsWith("leaf-transform", StringComparison.Ordinal));
        nested.Decorations.Should().Be(ItemCount, "the middle pipeline applies it once per item, and the leaf inherits the result");
    }

    private static PipelineContext CreateContext(bool withCollector) =>
        new(PipelineContextConfiguration.Default with
        {
            LineageFactory = new CollectorLineageFactory(withCollector ? new LineageCollector() : null),
        });

    private static Task RunAsync(IPipelineDefinition definition, PipelineContext context) =>
        new PipelineRunnerBuilder().UseLineage().Build().RunAsync(definition, context);

    private sealed class Outer(ILineageSink sink) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.EnableItemLevelLineage();
            _ = builder.AddLineageSink(sink);

            var middle = builder.AddComposite<int, int, Middle>("middle", CompositeContextConfiguration.InheritAll);
            _ = builder.Connect(builder.AddSource<int>(() => Enumerable.Range(1, ItemCount), "source"), middle);
            _ = builder.Connect(middle, builder.AddSink<int>(_ => { }, "sink"));
        }
    }

    public sealed class Middle : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.EnableItemLevelLineage();

            var leaf = builder.AddComposite<int, int, Leaf>("leaf", CompositeContextConfiguration.InheritAll);
            _ = builder.Connect(builder.AddCompositeInput<int>("middle-in"), leaf);
            _ = builder.Connect(leaf, builder.AddCompositeOutput<int>("middle-out"));
        }
    }

    public sealed class Leaf : IPipelineDefinition
    {
        public const string OwnSinkKey = "testing.leaf.sink";

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.EnableItemLevelLineage();

            if (context.Items.TryGetValue(OwnSinkKey, out var ownSink))
                _ = builder.AddLineageSink((ILineageSink)ownSink);

            var transform = builder.AddTransform<int, int>(x => x, "leaf-transform");
            _ = builder.Connect(builder.AddCompositeInput<int>("leaf-in"), transform);
            _ = builder.Connect(transform, builder.AddCompositeOutput<int>("leaf-out"));
        }
    }

    private sealed class RecordingDecorator
    {
        private readonly ConcurrentQueue<LineageRecord> _forwarded = new();
        private int _decorations;

        // A new delegate on each read, as a caller who assigns a method group gets.
        public Func<ILineageSink?, ILineageSink?> Hook => Decorate;

        public int Decorations => _decorations;

        public IReadOnlyCollection<LineageRecord> Forwarded => _forwarded;

        private ILineageSink? Decorate(ILineageSink? inner)
        {
            _ = Interlocked.Increment(ref _decorations);
            return new ForwardingSink(inner, _forwarded);
        }
    }

    private sealed class ForwardingSink(ILineageSink? inner, ConcurrentQueue<LineageRecord> forwarded) : ILineageSink
    {
        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken)
        {
            forwarded.Enqueue(record);
            return inner?.RecordAsync(record, cancellationToken) ?? Task.CompletedTask;
        }
    }

    private sealed class RecordingSink : ILineageSink
    {
        private readonly ConcurrentQueue<LineageRecord> _records = new();

        public IReadOnlyCollection<LineageRecord> Records => _records;

        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken)
        {
            _records.Enqueue(record);
            return Task.CompletedTask;
        }
    }

    private sealed class CollectorLineageFactory(ILineageCollector? collector) : ILineageFactory
    {
        public ILineageSink? CreateLineageSink(Type sinkType) => null;

        public IPipelineLineageSink? CreatePipelineLineageSink(Type sinkType) => null;

        public IPipelineLineageSinkProvider? ResolvePipelineLineageSinkProvider() => null;

        public ILineageCollector? ResolveLineageCollector() => collector;

        public PipelineLineageReport? CreateLineageReport(string pipelineName, Guid pipelineId, PipelineGraph graph, Guid runId) => null;
    }
}
