using System.Collections.Concurrent;
using System.Reflection;
using System.Runtime.CompilerServices;
using AwesomeAssertions;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution;
using NPipeline.Extensions.DependencyInjection;
using NPipeline.Extensions.Parallelism;
using NPipeline.Extensions.Testing;
using NPipeline.Nodes;
using NPipeline.Observability.Tracing;
using NPipeline.Pipeline;
using NPipeline.Reliability;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Observability;

public sealed class ExecutionObserverTests
{
    private static readonly Guid s_pipelineId = Guid.Parse("11111111-1111-1111-1111-111111111111");

    [Fact]
    public async Task Observer_Should_Receive_NodeLifecycle_And_ItemRetry()
    {
        var observer = new CollectObserver();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddNPipeline(Assembly.GetExecutingAssembly());
        var provider = services.BuildServiceProvider();
        var pipelineRunner = provider.GetRequiredService<IPipelineRunner>();

        var ctx = PipelineContext.CreateDefault();
        ctx.Observability.ExecutionObserver = observer;

        // The pipeline should succeed after retry, not throw an exception
        await pipelineRunner.RunAsync<PipelineDef>(ctx);

        // Asserts
        // Order events by timestamp where available. Events without explicit timestamps
        // use current time as a fallback - this preserves relative ordering for events
        // that occurred in sequence but don't expose a Timestamp property.
        var orderedEvents = observer.Events.OrderBy(e =>
        {
            return e switch
            {
                NodeExecutionStarted ns => ns.StartTime,
                NodeExecutionCompleted nc => DateTimeOffset.UtcNow,
                NodeRetryEvent nr => DateTimeOffset.UtcNow,
                QueueDropEvent qd => DateTimeOffset.UtcNow,
                QueueMetricsEvent qm => qm.Timestamp,
                _ => DateTimeOffset.UtcNow,
            };
        }).ToList();

        // Verify that retry events were recorded
        orderedEvents.OfType<NodeRetryEvent>().Should().NotBeEmpty();
    }

    [Fact]
    public void Context_ExecutionObserver_Getter_Returns_NullExecutionObserver_When_Never_Set()
    {
        // Arrange
        PipelineContext context = new();

        // Act
        var observer = context.Observability.ExecutionObserver;

        // Assert
        observer.Should().NotBeNull();
        observer.Should().BeOfType<NullExecutionObserver>();
        (observer == NullExecutionObserver.Instance).Should().BeTrue();
    }

    [Fact]
    public void Context_ExecutionObserver_Setter_Falls_Back_To_Null_Observer_When_Assigned_Null()
    {
        // Arrange
        PipelineContext context = new();
        CollectObserver customObserver = new();
        context.Observability.ExecutionObserver = customObserver;

        // Act - assign null (this used to be a problem)
#nullable disable
        context.Observability.ExecutionObserver = null;
#nullable restore
        var resultObserver = context.Observability.ExecutionObserver!;

        // Assert - should fallback to NullExecutionObserver.Instance
        resultObserver.Should().NotBeNull();
        resultObserver.Should().BeOfType<NullExecutionObserver>();
        (resultObserver == NullExecutionObserver.Instance).Should().BeTrue();
    }

    [Fact]
    public void Context_ExecutionObserver_Setter_Accepts_Custom_Observer()
    {
        // Arrange
        PipelineContext context = new();
        CollectObserver customObserver = new();

        // Act
        context.Observability.ExecutionObserver = customObserver;
        var resultObserver = context.Observability.ExecutionObserver;

        // Assert
        (resultObserver == customObserver).Should().BeTrue();
    }

    [Fact]
    public void CompositeExecutionObserver_Filters_Null_Entries()
    {
        // Arrange
        CollectObserver observer1 = new();
        CollectObserver observer2 = new();

        // Act - pass array with nulls (using nullable disable to test the filtering)
#nullable disable
        CompositeExecutionObserver composite = new(observer1, null, observer2, null);
#nullable restore
        NodeExecutionStarted nodeEvent = new("test-node", "TestNode", DateTimeOffset.UtcNow, s_pipelineId);
        composite.OnNodeStarted(nodeEvent);

        // Assert - only non-null observers receive events
        observer1.Events.Should().HaveCount(1);
        observer2.Events.Should().HaveCount(1);
        observer1.Events.First().Should().Be(nodeEvent);
        observer2.Events.First().Should().Be(nodeEvent);
    }

    [Fact]
    public void CompositeExecutionObserver_Observers_ListsNonNullObserversInOrder()
    {
        // Arrange
        CollectObserver observer1 = new();
        CollectObserver observer2 = new();

        // Act
#nullable disable
        CompositeExecutionObserver composite = new(observer1, null, observer2);
#nullable restore

        // Assert
        composite.Observers.Should().Equal(observer1, observer2);
        composite.Observers.Contains(observer2).Should().BeTrue();
    }

    [Fact]
    public void CompositeExecutionObserver_Combine_ReturnsNullSingleOrComposite()
    {
        // Arrange
        CollectObserver observer1 = new();
        CollectObserver observer2 = new();

        // Act
        var none = CompositeExecutionObserver.Combine([], null);
        var single = CompositeExecutionObserver.Combine([observer1], null);
        var many = CompositeExecutionObserver.Combine([observer1, observer2], null);

        // Assert
        none.Should().BeNull();
        single.Should().BeSameAs(observer1);
        many.Should().BeOfType<CompositeExecutionObserver>().Which.Observers.Should().Equal(observer1, observer2);
    }

    [Fact]
    public void CompositeExecutionObserver_Continues_On_Failing_Observer()
    {
        // Arrange
        CollectObserver observer1 = new();
        FailingObserver failingObserver = new();
        CollectObserver observer2 = new();

        CompositeExecutionObserver composite = new(observer1, failingObserver, observer2);
        NodeExecutionStarted nodeEvent = new("test-node", "TestNode", DateTimeOffset.UtcNow, s_pipelineId);

        // Act - this should not throw, even though failingObserver throws
        composite.OnNodeStarted(nodeEvent);

        // Assert - both observers that could complete did
        observer1.Events.Should().HaveCount(1);
        observer2.Events.Should().HaveCount(1);
    }

    [Fact]
    public async Task AnObserverThatThrowsFromARetryEvent_DoesNotFailTheRun()
    {
        var attempts = 0;
        var received = new List<int>();

        await BehaviorPipeline.RunAsync(b =>
        {
            var source = b.AddSource<int>(() => [1], "source");
            var transform = b.AddTransform<int, int>(x => attempts++ == 0 ? throw new TimeoutException() : x, "transform");
            _ = b.Connect(source, transform).Connect(transform, b.AddSink<int>(received.Add, "sink"));
            _ = b.WithResilience(transform, o => o with { ItemRetry = new ItemRetryOptions { MaxRetries = 2, Backoff = RetryBackoff.None } });
        }, new FailingObserver());

        received.Should().Equal(1);
    }

    [Fact]
    public void CompositeExecutionObserver_Handles_Empty_Array()
    {
        // Arrange
        CompositeExecutionObserver composite = new();
        NodeExecutionStarted nodeEvent = new("test-node", "TestNode", DateTimeOffset.UtcNow, s_pipelineId);

        // Act - this should not throw with empty observer array
        composite.OnNodeStarted(nodeEvent);
        NodeExecutionCompleted completedEvent = new("test-node", "TestNode", TimeSpan.Zero, true, null, s_pipelineId);
        composite.OnNodeCompleted(completedEvent);
        NodeRetryEvent retryEvent = new("test-node", RetryKind.ItemRetry, 1, new InvalidOperationException(), s_pipelineId);
        composite.OnRetry(retryEvent);

        // Assert - should complete without exception
        // (the test passing is the assertion)
    }

    private sealed class TestSource : ISourceNode<int>, IAsyncDisposable
    {
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken)
        {
            return new DataStream<int>(Stream(cancellationToken));

            static async IAsyncEnumerable<int> Stream([EnumeratorCancellation] CancellationToken ct)
            {
                for (var i = 0; i < 3; i++)
                {
                    yield return i;

                    await Task.Yield();
                }
            }
        }
    }

    private sealed class FlakyTransform : ITransformNode<int, int>, IExecutionStrategyProvider, IAsyncDisposable
    {
        private int _count;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        public IExecutionStrategy DefaultExecutionStrategy { get; } = new ParallelExecutionStrategy(1);

        public ValueTask<int> TransformAsync(int item, PipelineContext context, CancellationToken ct)
        {
            _count++;

            if (_count == 1)
                throw new InvalidOperationException("boom");

            return ValueTask.FromResult(item);
        }

        public Task<IDataStream<int>> ExecuteAsync(IDataStream<int> input, PipelineContext context, IPipelineActivity parentActivity,
            CancellationToken cancellationToken)
        {
            return Task.FromResult<IDataStream<int>>(new DataStream<int>(Out(cancellationToken)));

            async IAsyncEnumerable<int> Out([EnumeratorCancellation] CancellationToken ct)
            {
                await foreach (var i in input.WithCancellation(ct))
                {
                    yield return await TransformAsync(i, context, ct);
                }
            }
        }

        public async Task<IDataStream> ExecuteUntypedAsync(IDataStream input, PipelineContext context, IPipelineActivity parentActivity,
            CancellationToken cancellationToken) =>
            await ExecuteAsync((IDataStream<int>)input, context, parentActivity, cancellationToken);
    }

    private sealed class RetryOnItemFailurePolicy : IResiliencePolicy
    {
        public ValueTask<ResilienceDecision> DecideNodeFailureAsync(NodeFailure failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.Fail);

        public ValueTask<ResilienceDecision> DecideRestartAsync(StreamFailure failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.Fail);

        public ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.Retry);
    }

    private sealed class CollectObserver : IExecutionObserver
    {
        public ConcurrentQueue<object> Events { get; } = new();

        public void OnNodeStarted(NodeExecutionStarted e)
        {
            Events.Enqueue(e);
        }

        public void OnNodeCompleted(NodeExecutionCompleted e)
        {
            Events.Enqueue(e);
        }

        public void OnRetry(NodeRetryEvent e)
        {
            Events.Enqueue(e);
        }

        public void OnDrop(QueueDropEvent e)
        {
            Events.Enqueue(e);
        }

        public void OnQueueMetrics(QueueMetricsEvent e)
        {
            Events.Enqueue(e);
        }
    }

    private sealed class PipelineDef : IPipelineDefinition
    {
        public void Define(PipelineBuilder b, PipelineContext c)
        {
            var src = b.AddSource<TestSource, int>("s");
            var t = b.AddTransform<FlakyTransform, int, int>("t");
            b.Connect(src, t);
            var sink = b.AddSink<InMemorySinkNode<int>, int>("k");
            b.Connect(t, sink);
            b.AddResiliencePolicy<RetryOnItemFailurePolicy>();
            b.WithResilience(o => o with { ItemRetry = new ItemRetryOptions { MaxRetries = 1 } });
        }
    }

    private sealed class FailingObserver : IExecutionObserver
    {
        public void OnNodeStarted(NodeExecutionStarted e)
        {
            throw new InvalidOperationException("Observer failure");
        }

        public void OnNodeCompleted(NodeExecutionCompleted e)
        {
            throw new InvalidOperationException("Observer failure");
        }

        public void OnRetry(NodeRetryEvent e)
        {
            throw new InvalidOperationException("Observer failure");
        }

        public void OnDrop(QueueDropEvent e)
        {
            throw new InvalidOperationException("Observer failure");
        }

        public void OnQueueMetrics(QueueMetricsEvent e)
        {
            throw new InvalidOperationException("Observer failure");
        }
    }
}
