using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.ErrorHandling;

/// <summary>
///     Which dead-letter sink a run uses, and what happens when it has none or cannot create the one it was given.
/// </summary>
public sealed class DeadLetterSinkBindingTests
{
    [Fact]
    public async Task ASinkConfiguredOnTheContext_IsDecoratedOnce_HoweverManyRunsUseTheContext()
    {
        var sink = new CollectingDeadLetterSink();
        var decorated = new List<IDeadLetterSink?>();
        await using var context = new PipelineContext(PipelineContextConfiguration.WithErrorHandling(sink));

        context.Properties[PipelineContextKeys.DeadLetterSinkDecorator] = (Func<IDeadLetterSink?, IDeadLetterSink?>)(inner =>
        {
            decorated.Add(inner);
            return new ForwardingSink(inner!);
        });

        await PipelineRunner.Create().RunAsync(new BehaviorPipeline(DeadLetterItemOne), context);
        await PipelineRunner.Create().RunAsync(new BehaviorPipeline(DeadLetterItemOne), context);

        decorated.Should().ContainSingle().Which.Should().BeSameAs(sink);
        sink.Envelopes.Should().HaveCount(2);
    }

    [Theory]
    [InlineData("lookup")]
    [InlineData("branch")]
    public async Task ANodeThatDeadLettersWithNoSink_FailsBeforeTheSourceIsRead(string kind)
    {
        var read = 0;

        var act = () => BehaviorPipeline.RunAsync(b =>
        {
            var s = b.AddSource(() => Enumerable.Range(0, 5).Select(i =>
            {
                read++;
                return i;
            }), "source");

            var node = kind == "lookup"
                ? b.AddInMemoryLookup<int, int, string, int>("node", new Dictionary<int, string>(), x => x, (x, _) => x)
                : b.AddBranch<int>(_ => Task.CompletedTask, "node");

            _ = b.Connect(s, node).Connect(node, b.AddSink<int>(_ => { }, "sink"));
            _ = b.WithResilience(o => o with { OnItemFailure = ItemFailureAction.DeadLetter });
        });

        (await act.Should().ThrowAsync<DeadLetterSinkNotConfiguredException>()).Which.NodeId.Should().Be("node");
        read.Should().Be(0);
    }

    [Fact]
    public async Task ASinkTypeThatCannotBeCreated_FailsTheRunAndIsNamed()
    {
        var act = () => BehaviorPipeline.RunAsync(b =>
        {
            DeadLetterItemOne(b);
            _ = b.AddDeadLetterSink<NeedsAConnectionString>();
        });

        (await act.Should().ThrowAsync<PipelineExecutionException>()).Which.Message.Should().Contain(nameof(NeedsAConnectionString));
    }

    private static void DeadLetterItemOne(PipelineBuilder builder)
    {
        var s = builder.AddSource<int>(() => [1, 2], "source");
        var t = builder.AddTransform<int, int>(x => x == 1 ? throw new FormatException() : x, "transform");
        _ = builder.Connect(s, t).Connect(t, builder.AddSink<int>(_ => { }, "sink"));
        _ = builder.WithResilience(t, o => o with { OnItemFailure = ItemFailureAction.DeadLetter });
    }

    private sealed class ForwardingSink(IDeadLetterSink inner) : IDeadLetterSink
    {
        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken) =>
            inner.HandleAsync(envelope, context, cancellationToken);
    }

    private sealed class NeedsAConnectionString(string connectionString) : IDeadLetterSink
    {
        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken) =>
            Task.FromResult(connectionString);
    }
}
