using System.Collections.Immutable;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.Branching;
using NPipeline.DataFlow.DataStreams;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Execution.Annotations;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Observability;
using NPipeline.Observability.Configuration;
using NPipeline.Observability.DependencyInjection;
using NPipeline.Observability.Metrics;
using NPipeline.Pipeline;

namespace NPipeline.Extensions.Observability.Tests;

public sealed class ObservabilitySurfaceTests
{
    [Fact]
    public void PipelineBegin_RecordsStart()
    {
        var surface = new ObservabilitySurface();
        var ctx = PipelineContext.CreateDefault();
        var act = surface.BeginPipeline<TestDefinition>(ctx);
        Assert.NotNull(act);
    }

    [Fact]
    public async Task PipelineComplete_EmitsBranchMetrics()
    {
        var surface = new ObservabilitySurface();
        var ctx = PipelineContext.CreateDefault();
        var metricsKey = ExecutionAnnotationKeys.BranchMetricsForNode("node1");
        ctx.Items[metricsKey] = new BranchMetrics();
        var act = surface.BeginPipeline<TestDefinition>(ctx);

        var graph = PipelineGraphBuilder.Create()
            .WithNodes(ImmutableList<NodeDefinition>.Empty)
            .WithEdges(ImmutableList<Edge>.Empty)
            .WithPreconfiguredNodeInstances(ImmutableDictionary<string, INode>.Empty)
            .Build();

        await surface.CompletePipeline<TestDefinition>(ctx, graph, act);
    }

    [Theory]
    [InlineData(nameof(IExecutionObserver.OnNodeStarted))]
    [InlineData(nameof(IExecutionObserver.OnNodeCompleted))]
    [InlineData(nameof(IExecutionObserver.OnNodeDataflowCompleted))]
    public async Task AnObserverThatThrows_DoesNotFailTheRun(string callback)
    {
        var observer = new ThrowingObserver(callback);
        var received = new List<int>();

        await using var provider = new ServiceCollection()
            .AddNPipeline()
            .AddNPipelineObservability(new ObservabilityExtensionOptions { AutoObserveAllNodes = true })
            .BuildServiceProvider();

        await using var scope = provider.CreateAsyncScope();
        await using var context = scope.ServiceProvider.GetRequiredService<IObservablePipelineContextFactory>().Create();
        context.Observability.ExecutionObserver = observer;

        await scope.ServiceProvider.GetRequiredService<IPipelineRunner>().RunAsync(new SourceToSink(received), context);

        Assert.Equal([1], received);
        Assert.True(observer.Thrown > 0);
        Assert.Same(observer, context.Observability.ExecutionObserver);
    }

    /// <summary>
    ///     The sinks are resolved once the nodes have finished, so a sink the container cannot create is reported, and the
    ///     completed run stands. Each registration order selects a different <see cref="IObservabilityFactory" />.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AMetricsSinkThatCannotBeCreated_IsLoggedAndDoesNotFailTheRun(bool coreRegisteredFirst)
    {
        var received = new List<int>();
        var errors = new ErrorLog();
        var services = new ServiceCollection().AddLogging(logging => logging.AddProvider(errors));

        if (coreRegisteredFirst)
            _ = services.AddNPipeline();

        _ = services.AddNPipelineObservability(_ => throw new IOException("Disk failure during init"), _ => throw new NotSupportedException());

        if (!coreRegisteredFirst)
            _ = services.AddNPipeline();

        await using var provider = services.BuildServiceProvider();
        await using var scope = provider.CreateAsyncScope();
        await using var context = scope.ServiceProvider.CreatePipelineContext();

        await scope.ServiceProvider.GetRequiredService<IPipelineRunner>().RunAsync(new SourceToSink(received), context);

        Assert.Equal([1], received);
        Assert.Equal("Disk failure during init", Assert.IsType<IOException>(Assert.Single(errors.Exceptions)).Message);
    }

    /// <summary>
    ///     Outputs are lazy, so the transform's exception ends the sink that reads it, and the sink is the node that completes.
    /// </summary>
    [Fact]
    public async Task ANodeStoppedByAnUpstreamFailure_IsLoggedWithTheNodeThatFailed()
    {
        var errors = new ErrorLog();

        await using var provider = new ServiceCollection()
            .AddLogging(logging => logging.AddProvider(errors))
            .AddNPipeline()
            .AddNPipelineObservability()
            .BuildServiceProvider();

        await using var scope = provider.CreateAsyncScope();
        await using var context = scope.ServiceProvider.CreatePipelineContext();

        _ = await Assert.ThrowsAsync<NodeExecutionException>(() =>
            scope.ServiceProvider.GetRequiredService<IPipelineRunner>().RunAsync(new FailingTransform(), context));

        Assert.Contains("Node sink stopped because upstream node transform failed", errors.Messages);
        Assert.DoesNotContain(errors.Messages, message => message.StartsWith("Node sink failed", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ASubPipelineWhoseMetricsCannotBeEmitted_IsStillReleasedFromTheCollector(bool genericOverload)
    {
        // FixedCollectorFactory throws when it is asked for a sink.
        var collector = new ObservabilityCollector(new FixedCollectorFactory(null));
        var surface = new ObservabilitySurface();

        await using var context = new PipelineContext(new PipelineContextConfiguration(
            ObservabilityFactory: new FixedCollectorFactory(collector)));

        context.RunIdentity.PipelineId = Guid.NewGuid();
        context.RunIdentity.ParentPipelineId = Guid.NewGuid();
        collector.RecordNodeStart("node", DateTimeOffset.UtcNow, context.RunIdentity.PipelineId);

        if (genericOverload)
            await surface.FailPipeline<TestDefinition>(context, new InvalidOperationException(), surface.BeginPipeline<TestDefinition>(context));
        else
        {
            var definitionType = typeof(TestDefinition);
            await surface.FailPipeline(definitionType, context, new InvalidOperationException(), surface.BeginPipeline(definitionType, context));
        }

        Assert.Empty(collector.GetNodeMetrics());
    }

    [Fact]
    public async Task PipelineFail_RecordsException()
    {
        var surface = new ObservabilitySurface();
        var ctx = PipelineContext.CreateDefault();
        var act = surface.BeginPipeline<TestDefinition>(ctx);
        await surface.FailPipeline<TestDefinition>(ctx, new InvalidOperationException("boom"), act);
    }

    [Fact]
    public void NodeSuccess_EmitsObserverEvents()
    {
        var surface = new ObservabilitySurface();
        var observer = new CollectObserver();
        var ctx = PipelineContext.CreateDefault();
        ctx.Observability.ExecutionObserver = observer;

        var def = new NodeDefinition(
            new NodeIdentity("n1", "n1"),
            new NodeTypeSystem(typeof(DummyNode), NodeKind.Source, null, typeof(object)),
            new NodeExecutionConfig(),
            new NodeMergeConfig(),
            new NodeLineageConfig());

        var inst = new DummyNode();

        var graph = PipelineGraphBuilder.Create()
            .WithNodes(ImmutableList<NodeDefinition>.Empty)
            .WithEdges(ImmutableList<Edge>.Empty)
            .WithPreconfiguredNodeInstances(ImmutableDictionary<string, INode>.Empty)
            .Build();

        var scope = surface.BeginNode(ctx, graph, def, inst);
        var completed = surface.CompleteNodeSuccess(ctx, scope);
        Assert.Single(observer.Started);
        Assert.Single(observer.Completed);
        Assert.True(completed.Success);
    }

    [Fact]
    public void NodeFailure_EmitsFailureEvent()
    {
        var surface = new ObservabilitySurface();
        var observer = new CollectObserver();
        var ctx = PipelineContext.CreateDefault();
        ctx.Observability.ExecutionObserver = observer;

        var def = new NodeDefinition(
            new NodeIdentity("n1", "n1"),
            new NodeTypeSystem(typeof(DummyNode), NodeKind.Source, null, typeof(object)),
            new NodeExecutionConfig(),
            new NodeMergeConfig(),
            new NodeLineageConfig());

        var inst = new DummyNode();

        var graph = PipelineGraphBuilder.Create()
            .WithNodes(ImmutableList<NodeDefinition>.Empty)
            .WithEdges(ImmutableList<Edge>.Empty)
            .WithPreconfiguredNodeInstances(ImmutableDictionary<string, INode>.Empty)
            .Build();

        var scope = surface.BeginNode(ctx, graph, def, inst);
        var completed = surface.CompleteNodeFailure(ctx, scope, new Exception("fail"));
        Assert.Single(observer.Started);
        Assert.Single(observer.Completed);
        Assert.False(completed.Success);
        Assert.NotNull(completed.Error);
    }

    [Fact]
    public void NodeSuccess_WithAutoObservabilityScope_EmitsDataflowCompletionOnScopeDispose()
    {
        var collector = new ObservabilityCollector(new FixedCollectorFactory(null!));
        var factory = new FixedCollectorFactory(collector);
        var surface = new ObservabilitySurface();
        var observer = new CollectObserver();
        var ctx = new PipelineContext(PipelineContextConfiguration.WithFactories(observabilityFactory: factory));
        ctx.Observability.ExecutionObserver = observer;

        var def = new NodeDefinition(
            new NodeIdentity("n1", "n1"),
            new NodeTypeSystem(typeof(DummyNode), NodeKind.Source, null, typeof(object)),
            new NodeExecutionConfig(),
            new NodeMergeConfig(),
            new NodeLineageConfig());

        var inst = new DummyNode();

        var annotations = ImmutableDictionary<string, object>.Empty
            .Add("NPipeline.Observability.Options:n1", ObservabilityOptions.Default);

        var graph = PipelineGraphBuilder.Create()
            .WithNodes(ImmutableList<NodeDefinition>.Empty)
            .WithEdges(ImmutableList<Edge>.Empty)
            .WithNodeExecutionAnnotations(annotations)
            .WithPreconfiguredNodeInstances(ImmutableDictionary<string, INode>.Empty)
            .Build();

        var scope = surface.BeginNode(ctx, graph, def, inst);
        var completed = surface.CompleteNodeSuccess(ctx, scope);

        Assert.Single(observer.Started);
        Assert.Single(observer.Completed);
        Assert.Empty(observer.DataflowCompleted);
        Assert.True(completed.Success);

        using (var streamScope = ctx.NodeEnvironment.NodeExecutionScopeRegistry.BeginNodeScope("n1"))
        {
            streamScope.IncrementProcessed();
        }

        Assert.Single(observer.DataflowCompleted);
        Assert.Equal("n1", observer.DataflowCompleted[0].NodeId);
        Assert.True(observer.DataflowCompleted[0].Success);
    }

    private sealed class TestDefinition : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
        }
    }

    private sealed class DummyNode : ISourceNode<object>
    {
        public IDataStream<object> OpenStream(PipelineContext context, CancellationToken cancellationToken) =>
            new InMemoryDataStream<object>(new List<object> { 1, 2, 3 }, "dummy");

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class CollectObserver : IExecutionObserver
    {
        public List<NodeExecutionStarted> Started { get; } = [];
        public List<NodeExecutionCompleted> Completed { get; } = [];
        public List<NodeDataflowCompleted> DataflowCompleted { get; } = [];
        public List<NodeRetryEvent> Retries { get; } = [];
        public List<QueueDropEvent> Drops { get; } = [];
        public List<QueueMetricsEvent> Metrics { get; } = [];

        public void OnNodeStarted(NodeExecutionStarted e)
        {
            Started.Add(e);
        }

        public void OnNodeCompleted(NodeExecutionCompleted e)
        {
            Completed.Add(e);
        }

        public void OnNodeDataflowCompleted(NodeDataflowCompleted e)
        {
            DataflowCompleted.Add(e);
        }

        public void OnRetry(NodeRetryEvent e)
        {
            Retries.Add(e);
        }

        public void OnDrop(QueueDropEvent e)
        {
            Drops.Add(e);
        }

        public void OnQueueMetrics(QueueMetricsEvent e)
        {
            Metrics.Add(e);
        }
    }

    private sealed class SourceToSink(List<int> received) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            _ = builder.Connect(builder.AddSource<int>(() => [1], "source"), builder.AddSink<int>(received.Add, "sink"));
        }
    }

    private sealed class FailingTransform : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var source = builder.AddSource<int>(() => [1], "source");
            var transform = builder.AddTransform<int, int>(_ => throw new FormatException(), "transform");
            _ = builder.Connect(source, transform).Connect(transform, builder.AddSink<int>(_ => { }, "sink"));
        }
    }

    private sealed class ThrowingObserver(string callback) : IExecutionObserver
    {
        public int Thrown { get; private set; }

        public void OnNodeStarted(NodeExecutionStarted e) => ThrowOn(nameof(OnNodeStarted));

        public void OnNodeCompleted(NodeExecutionCompleted e) => ThrowOn(nameof(OnNodeCompleted));

        public void OnNodeDataflowCompleted(NodeDataflowCompleted e) => ThrowOn(nameof(OnNodeDataflowCompleted));

        public void OnRetry(NodeRetryEvent e)
        {
        }

        public void OnDrop(QueueDropEvent e)
        {
        }

        public void OnQueueMetrics(QueueMetricsEvent e)
        {
        }

        private void ThrowOn(string raised)
        {
            if (raised != callback)
                return;

            Thrown++;
            throw new InvalidOperationException("observer bug");
        }
    }

    private sealed class ErrorLog : ILoggerProvider, ILogger
    {
        public List<Exception?> Exceptions { get; } = [];

        public List<string> Messages { get; } = [];

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Error;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            if (!IsEnabled(logLevel))
                return;

            Exceptions.Add(exception);
            Messages.Add(formatter(state, exception));
        }

        public ILogger CreateLogger(string categoryName) => this;

        public void Dispose()
        {
        }
    }

    private sealed class FixedCollectorFactory(IObservabilityCollector? collector) : IObservabilityFactory
    {
        private readonly IObservabilityCollector? _collector = collector;

        public IObservabilityCollector ResolveObservabilityCollector() => _collector ?? throw new NotSupportedException();

        public IMetricsSink? ResolveMetricsSink() => throw new NotSupportedException();

        public IPipelineMetricsSink? ResolvePipelineMetricsSink() => throw new NotSupportedException();
    }
}
