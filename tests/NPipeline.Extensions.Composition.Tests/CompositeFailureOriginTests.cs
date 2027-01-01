using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using Xunit;

namespace NPipeline.Extensions.Composition.Tests;

/// <summary>
///     A sub-pipeline's failure names the sub-pipeline's node that threw. It used to name the sub-pipeline's output node.
/// </summary>
public sealed class CompositeFailureOriginTests
{
    public enum SubPipeline
    {
        Fails,
        RetriesThenFails,
        NestsOneThatFails,
        RetriesANestedOneThatFails,
    }

    [Theory]
    [InlineData(SubPipeline.Fails)]
    [InlineData(SubPipeline.RetriesThenFails)]
    [InlineData(SubPipeline.NestsOneThatFails)]
    [InlineData(SubPipeline.RetriesANestedOneThatFails)]
    public async Task ADeadLetterOfAComposite_NamesTheNodeAndThePipelineThatFailed(SubPipeline subPipeline)
    {
        var sink = new BoundedInMemoryDeadLetterSink();
        await using var context = new PipelineContext();

        await PipelineRunner.Create().RunAsync(new Parent(subPipeline, b => b.AddDeadLetterSink(sink),
            o => o with { OnItemFailure = ItemFailureAction.DeadLetter }), context);

        var attribution = sink.Items.Should().ContainSingle().Which.Attribution;
        attribution.OriginNodeId.Should().Be("child-transform");
        attribution.DecisionNodeId.Should().Be("composite");
        attribution.DecisionPipelineId.Should().Be(context.RunIdentity.PipelineId);
        attribution.OriginPipelineId.Should().NotBe(context.RunIdentity.PipelineId).And.NotBe(Guid.Empty);
    }

    [Theory]
    [InlineData(SubPipeline.Fails)]
    [InlineData(SubPipeline.RetriesThenFails)]
    [InlineData(SubPipeline.NestsOneThatFails)]
    public async Task AFailedRun_NamesTheSubPipelinesNodeAndMarksTheCompositeFailed(SubPipeline subPipeline)
    {
        await using var context = new PipelineContext();
        var act = () => PipelineRunner.Create().RunAsync(new Parent(subPipeline), context);

        var failure = (await act.Should().ThrowAsync<NodeExecutionException>()).Which;
        failure.NodeId.Should().Be("child-transform");
        failure.PipelineId.Should().NotBeNull().And.NotBe(context.RunIdentity.PipelineId);

        context.NodeEnvironment.GetNodeStatus("source").Should().Be(NodeExecutionStatus.Completed);
        context.NodeEnvironment.GetNodeStatus("composite").Should().Be(NodeExecutionStatus.Failed);
    }

    [Fact]
    public async Task ACompositeThatRunsOutOfRetries_IsTheFailedNodeAndKeepsTheSubPipelinesFailure()
    {
        await using var context = new PipelineContext();

        var act = () => PipelineRunner.Create().RunAsync(new Parent(SubPipeline.Fails, configureComposite: RetryOnce), context);

        var failure = (await act.Should().ThrowAsync<NodeExecutionException>()).Which;
        failure.NodeId.Should().Be("composite");
        failure.PipelineId.Should().Be(context.RunIdentity.PipelineId);

        failure.InnerException.Should().BeOfType<RetryExhaustedException>()
            .Which.InnerException.Should().BeOfType<NodeExecutionException>()
            .Which.NodeId.Should().Be("child-transform");

        context.NodeEnvironment.GetNodeStatus("composite").Should().Be(NodeExecutionStatus.Failed);
    }

    [Fact]
    public async Task ACompositesOwnFailure_IsNotReplacedByTheSubPipelinesExhaustedRetries()
    {
        await using var context = new PipelineContext();

        var act = () => PipelineRunner.Create().RunAsync(
            new Parent(SubPipeline.RetriesThenFails, b => b.AddResiliencePolicy(new AlwaysDeadLetters())), context);

        var failure = (await act.Should().ThrowAsync<NodeExecutionException>()).Which;
        failure.NodeId.Should().Be("composite");
        failure.InnerException.Should().BeOfType<DeadLetterSinkNotConfiguredException>();
    }

    private static PipelineResilienceOptions RetryOnce(PipelineResilienceOptions options) => options with
    {
        ItemRetry = new ItemRetryOptions { MaxRetries = 1, Classifier = RetryClassifier.All, Backoff = RetryBackoff.None },
    };

    private sealed class Parent(
        SubPipeline subPipeline,
        Func<PipelineBuilder, PipelineBuilder>? configure = null,
        Func<PipelineResilienceOptions, PipelineResilienceOptions>? configureComposite = null) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var composite = subPipeline switch
            {
                SubPipeline.RetriesThenFails => builder.AddComposite<int, int, Retrying<Child>>("composite"),
                SubPipeline.NestsOneThatFails => builder.AddComposite<int, int, Middle>("composite"),
                SubPipeline.RetriesANestedOneThatFails => builder.AddComposite<int, int, Retrying<Middle>>("composite"),
                _ => builder.AddComposite<int, int, Child>("composite"),
            };

            _ = builder.Connect(builder.AddSource<int>(() => [1], "source"), composite);
            _ = builder.Connect(composite, builder.AddSink<int>(_ => { }, "sink"));
            _ = configure?.Invoke(builder);

            if (configureComposite is not null)
                _ = builder.WithResilience(composite, configureComposite);
        }
    }

    public sealed class Middle : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var child = builder.AddComposite<int, int, Child>("middle-composite");
            _ = builder.Connect(builder.AddCompositeInput<int>("in"), child).Connect(child, builder.AddCompositeOutput<int>("out"));
        }
    }

    public sealed class Child : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var transform = builder.AddTransform<int, int>(_ => throw new FormatException("boom"), "child-transform");
            _ = builder.Connect(builder.AddCompositeInput<int>("in"), transform).Connect(transform, builder.AddCompositeOutput<int>("out"));
        }
    }

    public sealed class Retrying<TDefinition> : IPipelineDefinition
        where TDefinition : IPipelineDefinition, new()
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            new TDefinition().Define(builder, context);
            _ = builder.WithResilience(RetryOnce);
        }
    }

    private sealed class AlwaysDeadLetters : ResiliencePolicyBase
    {
        public override ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.DeadLetter);
    }
}
