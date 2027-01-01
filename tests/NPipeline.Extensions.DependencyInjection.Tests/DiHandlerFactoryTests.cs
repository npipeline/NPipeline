using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.ErrorHandling;
using NPipeline.Lineage;
using NPipeline.Observability;
using NPipeline.Observability.Metrics;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Extensions.DependencyInjection.Tests;

public sealed class DiHandlerFactoryTests
{
    [Fact]
    public void CallerOwnsCreatedInstance_WithContainerResolvedSink_ReturnsFalse()
    {
        // Arrange - the container tracks what it resolves, so the run must leave it alone.
        var services = new ServiceCollection();
        services.AddSingleton<DisposableDeadLetterSink>();
        var serviceProvider = services.BuildServiceProvider();
        var factory = new DiHandlerFactory(serviceProvider);

        // Act
        var sink = factory.CreateDeadLetterSink(typeof(DisposableDeadLetterSink));

        // Assert
        _ = sink.Should().NotBeNull();
        factory.CallerOwnsCreatedInstance(sink!).Should().BeFalse("the container tracks the instance it resolved");
    }

    [Fact]
    public void CallerOwnsCreatedInstance_WithActivatorCreatedSink_ReturnsTrue()
    {
        // Arrange - the factory constructed the instance itself, so the caller owns it.
        var services = new ServiceCollection();
        var serviceProvider = services.BuildServiceProvider();
        var factory = new DiHandlerFactory(serviceProvider);

        // Act
        var sink = factory.CreateDeadLetterSink(typeof(DisposableDeadLetterSink));

        // Assert
        _ = sink.Should().NotBeNull();
        factory.CallerOwnsCreatedInstance(sink!).Should().BeTrue("the factory constructed the instance itself");
    }

    [Fact]
    public void CallerOwnsCreatedInstance_WithUnrelatedInstance_ReturnsTrue()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddSingleton<DisposableDeadLetterSink>();
        var serviceProvider = services.BuildServiceProvider();
        var factory = new DiHandlerFactory(serviceProvider);
        _ = factory.CreateDeadLetterSink(typeof(DisposableDeadLetterSink)); // resolve the container-owned instance

        // Act
        var unrelated = new DisposableDeadLetterSink();

        // Assert
        factory.CallerOwnsCreatedInstance(unrelated).Should().BeTrue("an instance the factory never handed out is the caller's");
    }

    [Fact]
    public void CreateDeadLetterSink_WhenADependencyIsMissing_ThrowsInsteadOfReturningNull()
    {
        var factory = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        var act = () => factory.CreateDeadLetterSink(typeof(SinkWithADependency));

        act.Should().Throw<InvalidOperationException>().WithMessage($"*{nameof(SinkDependency)}*");
    }

    [Fact]
    public void CallerOwnsCreatedInstance_ForAPolicy_IsFalseOnlyWhenTheContainerResolvedIt()
    {
        var services = new ServiceCollection();
        services.AddSingleton<DisposablePolicy>();
        var registered = new DiHandlerFactory(services.BuildServiceProvider());
        var unregistered = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        var resolved = registered.CreateResiliencePolicy(typeof(DisposablePolicy));
        var constructed = unregistered.CreateResiliencePolicy(typeof(DisposablePolicy));

        registered.CallerOwnsCreatedInstance(resolved!).Should().BeFalse("the container tracks the instance it resolved");
        unregistered.CallerOwnsCreatedInstance(constructed!).Should().BeTrue("the factory constructed the instance itself");
    }

    [Theory]
    [InlineData(typeof(string), "does not implement")]
    [InlineData(typeof(PolicyWithADependency), nameof(SinkDependency))]
    public void CreateResiliencePolicy_WhenThePolicyCannotBeCreated_ThrowsTheReason(Type policyType, string reason)
    {
        var factory = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        var act = () => factory.CreateResiliencePolicy(policyType);

        act.Should().Throw<InvalidOperationException>().WithMessage($"*{reason}*");
    }

    [Theory]
    [InlineData(typeof(string), "does not implement")]
    [InlineData(typeof(LineageSinkWithADependency), nameof(SinkDependency))]
    [InlineData(typeof(ThrowingLineageSink), "Disk failure during init")]
    public void CreateLineageSink_WhenTheSinkCannotBeCreated_ThrowsTheReason(Type sinkType, string reason)
    {
        var factory = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        var act = () => factory.CreateLineageSink(sinkType);

        act.Should().Throw<Exception>().WithMessage($"*{reason}*");
    }

    [Theory]
    [InlineData(typeof(string), "does not implement")]
    [InlineData(typeof(LineageSinkWithADependency), nameof(SinkDependency))]
    [InlineData(typeof(ThrowingLineageSink), "Disk failure during init")]
    public void CreatePipelineLineageSink_WhenTheSinkCannotBeCreated_ThrowsTheReason(Type sinkType, string reason)
    {
        var factory = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        var act = () => factory.CreatePipelineLineageSink(sinkType);

        act.Should().Throw<Exception>().WithMessage($"*{reason}*");
    }

    [Theory]
    [InlineData(typeof(IPipelineLineageSinkProvider))]
    [InlineData(typeof(ILineageCollector))]
    [InlineData(typeof(IObservabilityCollector))]
    [InlineData(typeof(IMetricsSink))]
    [InlineData(typeof(IPipelineMetricsSink))]
    public void Resolve_WhenTheRegisteredServiceCannotBeCreated_Throws(Type serviceType)
    {
        var services = new ServiceCollection();
        services.AddScoped(serviceType, _ => throw new IOException("Disk failure during init"));
        var factory = new DiHandlerFactory(services.BuildServiceProvider());

        var act = () => Resolve(factory, serviceType);

        act.Should().Throw<IOException>().WithMessage("Disk failure during init");
    }

    [Theory]
    [InlineData(typeof(IPipelineLineageSinkProvider))]
    [InlineData(typeof(ILineageCollector))]
    [InlineData(typeof(IObservabilityCollector))]
    [InlineData(typeof(IMetricsSink))]
    [InlineData(typeof(IPipelineMetricsSink))]
    public void Resolve_WhenNothingIsRegistered_ReturnsNull(Type serviceType)
    {
        var factory = new DiHandlerFactory(new ServiceCollection().BuildServiceProvider());

        Resolve(factory, serviceType).Should().BeNull();
    }

    [Fact]
    public async Task ALineageSinkProviderThatCannotBeCreated_FailsTheRunBeforeTheSourceIsRead()
    {
        // A delegate, not a class: other tests scan this assembly and would register a provider class.
        var services = new ServiceCollection();
        services.AddNPipeline(_ => { });
        services.AddScoped<IPipelineLineageSinkProvider>(_ => throw new IOException("Disk failure during init"));
        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        await using var context = scope.ServiceProvider.CreatePipelineContext();
        var runner = scope.ServiceProvider.GetRequiredService<IPipelineRunner>();
        var definition = new ReadTrackingPipeline();

        var act = () => runner.RunAsync(definition, context);

        (await act.Should().ThrowAsync<PipelineExecutionException>()).WithMessage("*Disk failure during init*");
        definition.SourceWasRead.Should().BeFalse();
    }

    private static object? Resolve(DiHandlerFactory factory, Type serviceType) => serviceType.Name switch
    {
        nameof(IPipelineLineageSinkProvider) => factory.ResolvePipelineLineageSinkProvider(),
        nameof(ILineageCollector) => factory.ResolveLineageCollector(),
        nameof(IObservabilityCollector) => factory.ResolveObservabilityCollector(),
        nameof(IMetricsSink) => factory.ResolveMetricsSink(),
        nameof(IPipelineMetricsSink) => factory.ResolvePipelineMetricsSink(),
        _ => throw new ArgumentOutOfRangeException(nameof(serviceType)),
    };

    private sealed class ReadTrackingPipeline : IPipelineDefinition
    {
        public bool SourceWasRead { get; private set; }

        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.Connect(builder.AddSource<int>(() =>
            {
                SourceWasRead = true;
                return [1];
            }, "source"), builder.AddSink<int>(_ => { }, "sink"));
        }
    }

    private sealed class SinkDependency;

    private sealed class LineageSinkWithADependency(SinkDependency dependency) : ILineageSink, IPipelineLineageSink
    {
        public Task RecordAsync(PipelineLineageReport report, CancellationToken cancellationToken) => Task.FromResult(dependency);

        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken) => Task.FromResult(dependency);
    }

    private sealed class ThrowingLineageSink : ILineageSink, IPipelineLineageSink
    {
        public ThrowingLineageSink()
        {
            throw new IOException("Disk failure during init");
        }

        public Task RecordAsync(PipelineLineageReport report, CancellationToken cancellationToken) => Task.CompletedTask;

        public Task RecordAsync(LineageRecord record, CancellationToken cancellationToken) => Task.CompletedTask;
    }

    private sealed class DisposablePolicy : ResiliencePolicyBase, IDisposable
    {
        public void Dispose()
        {
        }
    }

    private sealed class PolicyWithADependency(SinkDependency dependency) : ResiliencePolicyBase
    {
        public override string? ToString() => dependency.ToString();
    }

    private sealed class SinkWithADependency(SinkDependency dependency) : IDeadLetterSink
    {
        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken) =>
            Task.FromResult(dependency);
    }

    private sealed class DisposableDeadLetterSink : IDeadLetterSink, IAsyncDisposable
    {
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }
}