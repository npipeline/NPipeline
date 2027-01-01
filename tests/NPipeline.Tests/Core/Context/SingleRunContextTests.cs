using AwesomeAssertions;
using NPipeline.Execution;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Core.Context;

/// <summary>
///     A context holds the state of one run, so it can be used for only one.
/// </summary>
public sealed class SingleRunContextTests
{
    [Fact]
    public async Task SecondRun_IsRefusedBeforeItStarts()
    {
        // Arrange
        await using var context = new PipelineContext();
        await PipelineRunner.Create().RunAsync<First>(context);
        var (pipelineId, runId, startTime) = (context.RunIdentity.PipelineId, context.RunIdentity.RunId, context.RunIdentity.PipelineStartTimeUtc);
        var defined = false;

        // Act - a different runner, because the rule belongs to the context
        var act = () => PipelineRunner.Create().RunAsync(new BehaviorPipeline(_ => defined = true), context);

        // Assert
        (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain(ErrorCodes.ContextAlreadyUsed);
        defined.Should().BeFalse();

        context.RunIdentity.PipelineName.Should().Be(nameof(First), "the refused run must not change what the context says about the first");
        context.RunIdentity.PipelineId.Should().Be(pipelineId);
        context.RunIdentity.RunId.Should().Be(runId);
        context.RunIdentity.PipelineStartTimeUtc.Should().Be(startTime);
    }

    [Fact]
    public async Task SecondRun_AfterAFailedRun_IsRefused()
    {
        // Arrange
        await using var context = new PipelineContext();
        var fail = () => PipelineRunner.Create().RunAsync(new BehaviorPipeline(_ => throw new FormatException("bad definition")), context);
        _ = await fail.Should().ThrowAsync<Exception>();

        // Act
        var act = () => PipelineRunner.Create().RunAsync<First>(context);

        // Assert
        (await act.Should().ThrowAsync<InvalidOperationException>()).Which.Message.Should().Contain(ErrorCodes.ContextAlreadyUsed);
    }

    [Fact]
    public async Task SimultaneousRuns_LetExactlyOneThrough()
    {
        for (var attempt = 0; attempt < 200; attempt++)
        {
            // Arrange
            await using var context = new PipelineContext();
            var runner = PipelineRunner.Create();
            using var barrier = new Barrier(2);

            // Act
            var outcomes = await Task.WhenAll(RunAsync(), RunAsync());

            // Assert
            outcomes.Should().ContainSingle(static error => error == null)
                .And.ContainSingle(static error => error is InvalidOperationException && error.Message.Contains(ErrorCodes.ContextAlreadyUsed));

            Task<Exception?> RunAsync() => Task.Factory.StartNew(SignalAndRunAsync, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default)
                .Unwrap();

            async Task<Exception?> SignalAndRunAsync()
            {
                barrier.SignalAndWait();
                return await Record.ExceptionAsync(() => runner.RunAsync<First>(context));
            }
        }
    }

    private sealed class First : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) =>
            builder.Connect(builder.AddSource<int>(() => [1], "source"), builder.AddSink<int>(_ => { }, "sink"));
    }
}
