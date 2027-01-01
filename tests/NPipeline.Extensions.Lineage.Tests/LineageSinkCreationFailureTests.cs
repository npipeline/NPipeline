using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Lineage;
using NPipeline.Lineage.DependencyInjection;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Lineage.Tests;

/// <summary>
///     A lineage sink registered by type that cannot be created fails the run. It used to run without the sink, so the
///     lineage was silently lost.
/// </summary>
public sealed class LineageSinkCreationFailureTests
{
    private static int _itemsRead;

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WithoutDependencyInjection_TheRunFailsBeforeTheSourceIsRead(bool pipelineLevel)
    {
        var runner = new PipelineRunnerBuilder().UseLineage().Build();
        await using var context = new PipelineContext();

        await AssertFailsAsync(pipelineLevel, definition => runner.RunAsync(definition, context));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WithDependencyInjection_TheRunFailsBeforeTheSourceIsRead(bool pipelineLevel)
    {
        var services = new ServiceCollection();
        services.AddNPipeline(_ => { });
        services.AddNPipelineLineage();
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        await using var context = scope.ServiceProvider.CreatePipelineContext();
        var runner = scope.ServiceProvider.GetRequiredService<IPipelineRunner>();

        await AssertFailsAsync(pipelineLevel, definition => runner.RunAsync(definition, context));
    }

    private static async Task AssertFailsAsync(bool pipelineLevel, Func<IPipelineDefinition, Task> run)
    {
        _itemsRead = 0;

        var act = () => run(new UncreatableSinkPipeline(pipelineLevel));

        var exception = (await act.Should().ThrowAsync<PipelineExecutionException>()).Which;
        exception.Message.Should().Contain(nameof(NeedsAConnection)).And.Contain("Unable to create the");
        exception.InnerException.Should().BeOfType<InvalidOperationException>();
        _itemsRead.Should().Be(0);
    }

    private sealed class UncreatableSinkPipeline(bool pipelineLevel) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = pipelineLevel
                ? builder.AddPipelineLineageSink<NeedsAConnection>()
                : builder.EnableItemLevelLineage().AddLineageSink<NeedsAConnection>();

            var source = builder.AddSource(() => Enumerable.Range(0, 3).Select(i =>
            {
                _itemsRead++;
                return i;
            }), "source");

            _ = builder.Connect(source, builder.AddSink<int>(_ => { }, "sink"));
        }
    }

    private interface IConnection;

    private sealed class NeedsAConnection(IConnection connection) : ILineageSink, IPipelineLineageSink
    {
        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken) => Task.FromResult(connection);

        public Task RecordAsync(PipelineLineageReport report, CancellationToken cancellationToken) => Task.FromResult(connection);
    }
}
