// ReSharper disable ClassNeverInstantiated.Local

using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.ErrorHandling;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Extensions.DependencyInjection.Tests;

/// <summary>
///     A pipeline that sets its resilience policy by type gets it from the container, like a dead-letter sink.
/// </summary>
public sealed class ResiliencePolicyResolutionTests
{
    [Fact]
    public async Task RegisteredPolicyWithDependencies_DecidesTheFailuresOfTheRun()
    {
        var journal = new PolicyJournal();
        var services = new ServiceCollection();
        services.AddSingleton(journal);
        services.AddNPipeline(b => b.AddResiliencePolicy<JournalingPolicy>());
        await using var provider = services.BuildServiceProvider();

        // The run completes only if the policy skips the item that fails.
        await provider.RunPipelineAsync<FailingItemPipeline>();

        journal.Decisions.Should().Be(1);
    }

    [Fact]
    public async Task PolicyRegisteredByInterface_IsResolvedFromTheContainer()
    {
        var journal = new PolicyJournal();
        var services = new ServiceCollection();
        services.AddNPipeline(_ => { });
        services.AddSingleton<IResiliencePolicy>(new JournalingPolicy(journal));
        await using var provider = services.BuildServiceProvider();

        await provider.RunPipelineAsync<InterfacePolicyPipeline>();

        journal.Decisions.Should().Be(1);
    }

    [Theory]
    [InlineData(ServiceLifetime.Transient)]
    [InlineData(ServiceLifetime.Scoped)]
    public async Task PolicyResolvedPerRun_IsDisposedOnceByTheContainer(ServiceLifetime lifetime)
    {
        var journal = new PolicyJournal();
        var services = new ServiceCollection();
        services.AddSingleton(journal);
        services.AddNPipeline(b => b.AddResiliencePolicy<JournalingPolicy>(lifetime));
        await using var provider = services.BuildServiceProvider();

        await provider.RunPipelineAsync<FailingItemPipeline>();

        journal.Created.Should().Be(1);
        journal.Disposed.Should().Be(1, "the run must not dispose an instance that the scope also disposes");
    }

    [Fact]
    public async Task SingletonPolicy_IsSharedByRunsAndOutlivesThem()
    {
        var journal = new PolicyJournal();
        var services = new ServiceCollection();
        services.AddSingleton(journal);
        services.AddNPipeline(b => b.AddResiliencePolicy<JournalingPolicy>(ServiceLifetime.Singleton));

        await using (var provider = services.BuildServiceProvider())
        {
            await provider.RunPipelineAsync<FailingItemPipeline>();
            await provider.RunPipelineAsync<FailingItemPipeline>();

            journal.Created.Should().Be(1);
            journal.Decisions.Should().Be(2);
            journal.Disposed.Should().Be(0, "a later run still needs the container's singleton");
        }

        journal.Disposed.Should().Be(1);
    }

    [Fact]
    public async Task UnregisteredPolicyWithDependencies_IsConstructedAndDisposedByTheRun()
    {
        var journal = new PolicyJournal();
        var services = new ServiceCollection();
        services.AddSingleton(journal);
        services.AddNPipeline(_ => { });
        await using var provider = services.BuildServiceProvider();

        await provider.RunPipelineAsync<FailingItemPipeline>();

        journal.Decisions.Should().Be(1);
        journal.Disposed.Should().Be(1, "the container never saw the instance, so the run releases it");
    }

    [Fact]
    public async Task PolicyWithAMissingDependency_FailsTheRunNamingThePolicyAndTheDependency()
    {
        var services = new ServiceCollection();
        services.AddNPipeline(b => b.AddResiliencePolicy<JournalingPolicy>());
        await using var provider = services.BuildServiceProvider();

        var act = () => provider.RunPipelineAsync<FailingItemPipeline>();

        (await act.Should().ThrowAsync<PipelineExecutionException>())
            .WithMessage($"*resilience policy*{nameof(JournalingPolicy)}*{nameof(PolicyJournal)}*");
    }

    private sealed class PolicyJournal
    {
        public int Created { get; set; }

        public int Decisions { get; set; }

        public int Disposed { get; set; }
    }

    private sealed class JournalingPolicy : ResiliencePolicyBase, IAsyncDisposable
    {
        private readonly PolicyJournal _journal;

        public JournalingPolicy(PolicyJournal journal)
        {
            _journal = journal;
            _journal.Created++;
        }

        public ValueTask DisposeAsync()
        {
            _journal.Disposed++;
            return ValueTask.CompletedTask;
        }

        public override ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken)
        {
            _journal.Decisions++;
            return ValueTask.FromResult(ResilienceDecision.Skip);
        }
    }

    private sealed class FailingItemPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            DefineFailingItem(builder);
            _ = builder.AddResiliencePolicy<JournalingPolicy>();
        }
    }

    private sealed class InterfacePolicyPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            DefineFailingItem(builder);
            _ = builder.AddResiliencePolicy<IResiliencePolicy>();
        }
    }

    private static void DefineFailingItem(PipelineBuilder builder)
    {
        var source = builder.AddSource<int>(() => [1, 2, 3], "source");

        var transform = builder.AddTransform<int, int>(
            item => item == 2 ? throw new InvalidOperationException("Item 2 fails") : item, "transform");

        var sink = builder.AddSink<int>(_ => { }, "sink");
        _ = builder.Connect(source, transform);
        _ = builder.Connect(transform, sink);
    }
}
