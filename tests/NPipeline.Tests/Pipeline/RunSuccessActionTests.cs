using AwesomeAssertions;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Tests.Pipeline;

/// <summary>
///     <see cref="PipelineContext.TryRegisterForRunSuccess" /> is for work that must not happen unless every sink has written
///     everything, so what matters most is when an action does not run.
/// </summary>
public sealed class RunSuccessActionTests
{
    private readonly List<string> _events = [];

    [Fact]
    public async Task Actions_run_in_order_after_the_sinks_finish_and_before_nodes_are_disposed()
    {
        await RunAsync(context =>
        {
            Register(context, "first").Should().BeTrue();
            Register(context, "second").Should().BeTrue();
        });

        _events.Should().Equal("sink finished", "first", "second", "source disposed");
    }

    [Fact]
    public async Task Actions_do_not_run_when_a_sink_fails_after_reading_everything()
    {
        var run = () => RunAsync(context => Register(context, "action"), () => throw new InvalidOperationException("boom"));

        _ = await run.Should().ThrowAsync<PipelineException>();
        _events.Should().Equal("source disposed");
    }

    [Fact]
    public async Task Actions_do_not_run_when_the_run_is_cancelled()
    {
        PipelineContext? context = null;

        var run = () => RunAsync(
            c =>
            {
                context = c;
                _ = Register(c, "action");
            },
            () =>
            {
                context!.RequestCancellation();
                context.CancellationToken.ThrowIfCancellationRequested();
            });

        _ = await run.Should().ThrowAsync<OperationCanceledException>();
        _events.Should().Equal("source disposed");
    }

    [Fact]
    public async Task An_action_that_throws_fails_the_run_but_not_the_other_actions()
    {
        var run = () => RunAsync(context =>
        {
            _ = context.TryRegisterForRunSuccess(_ => throw new IOException("disk full"));
            _ = Register(context, "second");
        });

        (await run.Should().ThrowAsync<PipelineExecutionException>()).WithInnerException<IOException>();
        _events.Should().Equal("sink finished", "second", "source disposed");
    }

    [Fact]
    public async Task Several_actions_that_throw_are_all_reported()
    {
        var run = () => RunAsync(context =>
        {
            _ = context.TryRegisterForRunSuccess(_ => throw new IOException("one"));
            _ = context.TryRegisterForRunSuccess(_ => throw new IOException("two"));
        });

        var error = (await run.Should().ThrowAsync<PipelineExecutionException>()).WithInnerException<AggregateException>().Which;
        error.InnerExceptions.Select(e => e.Message).Should().Equal("one", "two");
    }

    [Fact]
    public async Task Nothing_is_registered_outside_a_run_or_once_its_nodes_have_finished()
    {
        PipelineContext? context = null;
        bool? duringActions = null;

        Register(new PipelineContext(), "never run").Should().BeFalse();

        await RunAsync(c =>
        {
            context = c;

            _ = c.TryRegisterForRunSuccess(_ =>
            {
                duringActions = Register(c, "too late");
                return ValueTask.CompletedTask;
            });
        });

        duringActions.Should().BeFalse();
        Register(context!, "after the run").Should().BeFalse();
        _events.Should().Equal("sink finished", "source disposed");
    }

    [Fact]
    public async Task Nothing_stays_registered_after_a_failed_run()
    {
        PipelineContext? context = null;
        var run = () => RunAsync(c => context = c, () => throw new InvalidOperationException("boom"));

        _ = await run.Should().ThrowAsync<PipelineException>();

        Register(context!, "after the run").Should().BeFalse();
    }

    private bool Register(PipelineContext context, string name) =>
        context.TryRegisterForRunSuccess(_ =>
        {
            _events.Add(name);
            return ValueTask.CompletedTask;
        });

    private Task RunAsync(Action<PipelineContext> onOpen, Action? beforeSinkFinishes = null) =>
        PipelineRunner.Create().RunAsync(new Definition(_events, onOpen, beforeSinkFinishes), new PipelineContext());

    private sealed class Definition(List<string> events, Action<PipelineContext> onOpen, Action? beforeSinkFinishes) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) =>
            builder.Connect(builder.AddSource(new Source(events, onOpen), "source"), builder.AddSink(new Sink(events, beforeSinkFinishes), "sink"));
    }

    private sealed class Source(List<string> events, Action<PipelineContext> onOpen) : SourceNode<int>, IAsyncDisposable
    {
        public ValueTask DisposeAsync()
        {
            events.Add("source disposed");
            return ValueTask.CompletedTask;
        }

        public override IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken)
        {
            onOpen(context);
            return new DataStream<int>(new[] { 1, 2, 3 }.ToAsyncEnumerable(), "numbers");
        }
    }

    private sealed class Sink(List<string> events, Action? beforeFinishing) : SinkNode<int>
    {
        public override async Task ConsumeAsync(IDataStream<int> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
            }

            beforeFinishing?.Invoke();
            events.Add("sink finished");
        }
    }
}
