using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Attributes;
using NPipeline.DataFlow;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Lineage.DependencyInjection;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Lineage.Tests;

public sealed class LineageGraphCachingTests
{
    [Fact]
    public async Task CacheableGraph_IsReusedByRunsInDifferentScopes()
    {
        await using var provider = new ServiceCollection().AddNPipeline().AddNPipelineLineageCore().BuildServiceProvider();
        Definition.Defined = 0;

        for (var i = 0; i < 3; i++)
        {
            await using var scope = provider.CreateAsyncScope();
            await using var context = scope.ServiceProvider.CreatePipelineContext();
            await scope.ServiceProvider.GetRequiredService<IPipelineRunner>().RunAsync<Definition>(context);
        }

        Definition.Defined.Should().Be(1, "a graph is only reused with the lineage module it was built with");
    }

    [CacheableGraph]
    public sealed class Definition : IPipelineDefinition
    {
        public static int Defined { get; set; }

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            Defined++;
            _ = builder.EnableItemLevelLineage();
            _ = builder.Connect(builder.AddSource<Source, int>("source"), builder.AddSink<Sink, int>("sink"));
        }
    }

    public sealed class Source : SourceNode<int>
    {
        public override IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new NPipeline.DataFlow.DataStreams.InMemoryDataStream<int>([1, 2], "source");
    }

    public sealed class Sink : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }
        }
    }
}
