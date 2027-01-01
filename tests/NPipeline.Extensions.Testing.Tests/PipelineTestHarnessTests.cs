using AwesomeAssertions;
using NPipeline.Configuration;
using NPipeline.Extensions.Parallelism;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Extensions.Testing.Tests;

/// <summary>
///     Tests for PipelineTestHarness functionality.
/// </summary>
public class PipelineTestHarnessTests
{
    [Fact]
    public async Task RunAsync_WithSuccessfulPipeline_ReturnsSuccessfulResult()
    {
        // Arrange
        var result = await new PipelineTestHarness<SimplePipeline>()
            .RunAsync();

        // Assert
        result.AssertSuccess();
        result.AssertNoErrors();
        result.Duration.Should().BeGreaterThan(TimeSpan.Zero);
    }

    [Fact]
    public async Task RunAsync_WithFailingPipeline_CapturesError()
    {
        // Arrange & Act
        var result = await new PipelineTestHarness<FailingPipeline>()
            .CaptureErrors()
            .RunAsync();

        // Assert - the error is captured and allows execution to continue
        // With ResilienceDecision.Skip (default), the failed item is skipped at the item level,
        // the node completes successfully, and the downstream sink receives an empty stream.
        result.Errors.Should().HaveCount(1);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CaptureErrors_WhenThePipelineRegistersItsOwnPolicy_StillCapturesAndRunsThatPolicy(bool nodeLevel)
    {
        // A pipeline-registered policy (graph-level or node-level) outranks a context policy, so capturing must wrap
        // whichever policy the run resolves rather than compete with it.
        OwnPolicyPipeline.Policy = new CountingFailPolicy();
        OwnPolicyPipeline.NodeLevel = nodeLevel;

        var result = await new PipelineTestHarness<OwnPolicyPipeline>()
            .CaptureErrors()
            .RunAsync();

        result.Success.Should().BeTrue();
        result.Errors.Should().ContainSingle().Which.Should().BeOfType<InvalidOperationException>();
        OwnPolicyPipeline.Policy.ItemDecisions.Should().Be(1, "the pipeline's own policy still runs inside the capture");
    }

    [Fact]
    public async Task CaptureErrors_WhenANodeRunsInParallel_CapturesEveryError()
    {
        // Act
        var result = await new PipelineTestHarness<ParallelFailingPipeline>()
            .CaptureErrors()
            .RunAsync();

        // Assert
        result.Success.Should().BeTrue();
        result.Errors.Should().HaveCount(ParallelFailingPipeline.ItemCount);
        result.Errors.Should().AllBeOfType<InvalidOperationException>();
    }

    [Fact]
    public async Task CapturedErrors_CanBeReadWhileARunIsInProgress()
    {
        // Arrange
        var harness = new PipelineTestHarness<ParallelFailingPipeline>().CaptureErrors();
        var errors = harness.CapturedErrors;

        // Act
        var run = Task.Run(() => harness.RunAsync());
        var previousCount = 0;

        while (!run.IsCompleted)
        {
            var read = errors.ToList();
            read.Should().NotContainNulls();
            read.Count.Should().BeGreaterThanOrEqualTo(previousCount);
            previousCount = read.Count;
        }

        var result = await run;

        // Assert
        result.Success.Should().BeTrue();
        errors.Should().HaveCount(ParallelFailingPipeline.ItemCount, "a list read before the run shows what the run captures");
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(true, true)]
    public async Task RunAsync_UsesTheContextItWasGiven(bool captureErrors, bool passToken)
    {
        // Arrange
        using var cts = new CancellationTokenSource();
        var testDouble = new InMemorySinkNode<int>();
        var runId = Guid.NewGuid();

        var context = new PipelineContext(
            new PipelineContextConfiguration(OptimizationProfile: PipelineOptimizationProfile.HighThroughput)
            {
                RunId = runId,
                PipelineName = "configured-name",
            });

        context.NodeEnvironment.PreconfiguredNodeInstances["sink"] = testDouble;
        var harness = new PipelineTestHarness<NamedSinkPipeline>(context);

        if (captureErrors)
            _ = harness.CaptureErrors();

        // Act
        var result = passToken
            ? await harness.RunAsync(cts.Token)
            : await harness.RunAsync();

        // Assert
        result.AssertSuccess();
        testDouble.Items.Should().BeEquivalentTo([1, 2, 3]);
        result.Context.Should().BeSameAs(context, "a copy can leave out settings the test made");
        result.Context.RunIdentity.RunId.Should().Be(runId);
        result.Context.RunIdentity.PipelineName.Should().Be("configured-name");
        result.Context.ExecutionConfiguration.OptimizationProfile.Should().Be(PipelineOptimizationProfile.HighThroughput);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task RunAsync_WithAToken_ObservesThatTokenAndTheContextsOwn(bool cancelTheContextsOwn)
    {
        // Arrange
        using var contextCts = new CancellationTokenSource();
        using var runCts = new CancellationTokenSource();
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var harness = new PipelineTestHarness<WaitsForCancellationPipeline>(
                new PipelineContext(PipelineContextConfiguration.WithCancellation(contextCts.Token)))
            .WithContextItem(WaitsForCancellationTransform.StartedKey, started);

        // Act
        var run = harness.RunAsync(runCts.Token);
        await started.Task.WaitAsync(TimeSpan.FromSeconds(10));
        await (cancelTheContextsOwn ? contextCts : runCts).CancelAsync();
        var result = await run.WaitAsync(TimeSpan.FromSeconds(10));

        // Assert
        result.Success.Should().BeFalse();
        result.Errors.Should().ContainSingle().Which.Should().BeAssignableTo<OperationCanceledException>();
    }

    [Theory]
    [InlineData(false, false)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    public async Task RunAsync_ASecondTime_ReportsThatTheContextWasUsed(bool captureErrors, bool passToken)
    {
        // Arrange
        using var cts = new CancellationTokenSource();
        var harness = new PipelineTestHarness<SimplePipeline>();

        if (captureErrors)
            _ = harness.CaptureErrors();

        var token = passToken
            ? cts.Token
            : CancellationToken.None;

        (await harness.RunAsync(token)).AssertSuccess();

        // Act
        var second = await harness.RunAsync(token);

        // Assert
        second.Success.Should().BeFalse();
        second.Errors.Should().ContainSingle().Which.Message.Should().Contain("NP0429");
    }

    [Fact]
    public async Task WithParameter_AddsParameterToContext()
    {
        // Arrange
        var expectedKey = "test_param";
        var expectedValue = "test_value";

        // Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .WithParameter(expectedKey, expectedValue)
            .RunAsync();

        // Assert
        result.Context.Parameters[expectedKey].Should().Be(expectedValue);
    }

    [Fact]
    public async Task WithParameters_AddsMultipleParametersToContext()
    {
        // Arrange
        var parameters = new Dictionary<string, object>
        {
            { "param1", "value1" },
            { "param2", 42 },
            { "param3", true },
        };

        // Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .WithParameters(parameters)
            .RunAsync();

        // Assert
        result.Context.Parameters["param1"].Should().Be("value1");
        result.Context.Parameters["param2"].Should().Be(42);
        result.Context.Parameters["param3"].Should().Be(true);
    }

    [Fact]
    public async Task WithContextItem_AddsItemToContext()
    {
        // Arrange
        var expectedKey = "test_item";
        var expectedValue = new object();

        // Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .WithContextItem(expectedKey, expectedValue)
            .RunAsync();

        // Assert
        result.Context.Items[expectedKey].Should().Be(expectedValue);
    }

    [Fact]
    public async Task AssertCompletedWithin_PassesForFastPipeline()
    {
        // Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .RunAsync();

        // Assert - should not throw
        result.AssertCompletedWithin(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task GetSink_ReturnsInMemorySinkFromContext()
    {
        // Arrange & Act
        var result = await new PipelineTestHarness<PipelineWithSink>()
            .RunAsync();

        // Assert
        var sink = result.GetSink<InMemorySinkNode<int>>();
        sink.Should().NotBeNull();
    }

    [Fact]
    public async Task TryGetContextItem_ReturnsTrueForExistingItem()
    {
        // Arrange & Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .WithContextItem("test_key", "test_value")
            .RunAsync();

        // Assert
        var success = result.TryGetContextItem<string>("test_key", out var value);
        success.Should().BeTrue();
        value.Should().Be("test_value");
    }

    [Fact]
    public async Task TryGetContextItem_ReturnsFalseForMissingItem()
    {
        // Arrange & Act
        var result = await new PipelineTestHarness<SimplePipeline>()
            .RunAsync();

        // Assert
        var success = result.TryGetContextItem<string>("nonexistent_key", out var value);
        success.Should().BeFalse();
        value.Should().BeNull();
    }

    // --- Test Pipeline Definitions ---

    private sealed class SimplePipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1, 2, 3 });
            var sink = builder.AddInMemorySink<int>(context);
            builder.Connect(source, sink);
        }
    }

    private sealed class NamedSinkPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1, 2, 3 });
            var sink = builder.AddSink<InMemorySinkNode<int>, int>("sink");
            builder.Connect(source, sink);
        }
    }

    private sealed class WaitsForCancellationPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1 });
            var waiting = builder.AddTransform<WaitsForCancellationTransform, int, int>();
            var sink = builder.AddInMemorySink<int>(context);

            builder.Connect(source, waiting);
            builder.Connect(waiting, sink);
        }
    }

    private sealed class FailingPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1 });
            var failing = builder.AddTransform<AlwaysFailsTransform, int, int>();
            var sink = builder.AddInMemorySink<int>(context);

            builder.Connect(source, failing);
            builder.Connect(failing, sink);
        }
    }

    private sealed class ParallelFailingPipeline : IPipelineDefinition
    {
        public const int ItemCount = 2_000;

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(Enumerable.Range(0, ItemCount));

            var failing = builder.AddTransform<AlwaysFailsTransform, int, int>()
                .WithBlockingParallelism(builder, maxDegreeOfParallelism: 8);

            var sink = builder.AddInMemorySink<int>(context);

            builder.Connect(source, failing);
            builder.Connect(failing, sink);
        }
    }

    private sealed class CountingFailPolicy : ResiliencePolicyBase
    {
        public int ItemDecisions;

        public override ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken)
        {
            _ = Interlocked.Increment(ref ItemDecisions);
            return ValueTask.FromResult(ResilienceDecision.Fail);
        }
    }

    private sealed class OwnPolicyPipeline : IPipelineDefinition
    {
        public static CountingFailPolicy Policy = new();

        public static bool NodeLevel;

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1 });
            var failing = builder.AddTransform<AlwaysFailsTransform, int, int>();
            var sink = builder.AddInMemorySink<int>(context);

            builder.Connect(source, failing);
            builder.Connect(failing, sink);

            if (NodeLevel)
                builder.AddResiliencePolicy(failing, Policy);
            else
                builder.AddResiliencePolicy(Policy);
        }
    }

    private sealed class PipelineWithSink : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddInMemorySource(new[] { 1, 2, 3 });
            var sink = builder.AddInMemorySink<int>(context);
            builder.Connect(source, sink);
        }
    }

    private sealed class WaitsForCancellationTransform : TransformNode<int, int>
    {
        public const string StartedKey = "testing.started";

        public override async ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            ((TaskCompletionSource)context.Items[StartedKey]).SetResult();
            await Task.Delay(Timeout.Infinite, cancellationToken);
            return item;
        }
    }

    private sealed class AlwaysFailsTransform : TransformNode<int, int>
    {
        public override ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken) =>
            throw new InvalidOperationException("Expected failure for test");
    }
}
