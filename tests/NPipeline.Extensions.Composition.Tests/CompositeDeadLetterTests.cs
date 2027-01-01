using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using Xunit;

namespace NPipeline.Extensions.Composition.Tests;

/// <summary>
///     Dead letters from a sub-pipeline that uses its parent's sink.
/// </summary>
public sealed class CompositeDeadLetterTests
{
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ADeadLetterFromASubPipeline_PassesThroughTheDecoratorOnce(bool sinkIsOnTheContext)
    {
        var sink = new RecordingSink();
        var decorator = new RecordingSink { Inner = sink };

        await using var context = sinkIsOnTheContext
            ? new PipelineContext(PipelineContextConfiguration.WithErrorHandling(sink))
            : new PipelineContext();

        var decorations = 0;

        context.Properties[PipelineContextKeys.DeadLetterSinkDecorator] = (Func<IDeadLetterSink?, IDeadLetterSink?>)(inner =>
        {
            decorations++;
            return new RecordingSink { Inner = inner, Forwarded = decorator.Forwarded };
        });

        await PipelineRunner.Create().RunAsync(new Parent(sinkIsOnTheContext ? null : sink), context);

        sink.Items.Should().Equal(1, 2);
        decorator.Forwarded.Should().Equal(1, 2);
        decorations.Should().Be(1, "the sub-pipeline inherits the decorated sink");
    }

    private sealed class Parent(IDeadLetterSink? sink) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var composite = builder.AddComposite<int, int, Child>("composite");
            _ = builder.Connect(builder.AddSource<int>(() => [1, 2], "source"), composite);
            _ = builder.Connect(composite, builder.AddSink<int>(_ => { }, "sink"));

            // The child dead-letters the item and so produces no output, which the parent is told to skip.
            _ = builder.WithResilience(composite, o => o with { OnItemFailure = ItemFailureAction.Skip });

            if (sink is not null)
                _ = builder.AddDeadLetterSink(sink);
        }
    }

    public sealed class Child : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var transform = builder.AddTransform<int, int>(_ => throw new FormatException(), "child-transform");
            _ = builder.Connect(builder.AddCompositeInput<int>("in"), transform).Connect(transform, builder.AddCompositeOutput<int>("out"));
            _ = builder.WithResilience(transform, o => o with { OnItemFailure = ItemFailureAction.DeadLetter });
        }
    }

    private sealed class RecordingSink : IDeadLetterSink
    {
        public IDeadLetterSink? Inner { get; init; }

        public List<object> Forwarded { get; init; } = [];

        public List<object> Items { get; } = [];

        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken)
        {
            if (Inner is null)
            {
                Items.Add(envelope.Item);
                return Task.CompletedTask;
            }

            Forwarded.Add(envelope.Item);
            return Inner.HandleAsync(envelope, context, cancellationToken);
        }
    }
}
