using AwesomeAssertions;
using NPipeline.Execution;
using NPipeline.Observability;

namespace NPipeline.Tests.Core.Execution;

public sealed class NodeExecutionScopeRegistryTests
{
    [Fact]
    public void BeginNodeScope_WithMissingNodeId_ThrowsArgumentException()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();

        // Act
        // Assert
        var act = () => registry.BeginNodeScope(string.Empty);
        _ = act.Should().Throw<ArgumentException>();
    }

    [Fact]
    public void BeginNodeScope_WithRegisteredScope_TracksCountsAndDisposes()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        registry.RegisterNodeObservabilityScope("node-a", scope);

        // Act
        using (var handle = registry.BeginNodeScope("node-a"))
        {
            handle.IncrementProcessed();
            handle.IncrementEmitted();
        }

        // Assert
        _ = scope.Processed.Should().Be(1);
        _ = scope.Emitted.Should().Be(1);
        _ = scope.DisposeCount.Should().Be(1);

        // A second begin after disposal should be a no-op scope.
        using var noOpHandle = registry.BeginNodeScope("node-a");
        noOpHandle.IncrementProcessed();
        noOpHandle.IncrementEmitted();

        _ = scope.Processed.Should().Be(1);
        _ = scope.Emitted.Should().Be(1);
    }

    [Fact]
    public void IncrementProcessedByIndex_AcrossAttempts_CountsEachIndexOnceAndReportsReplays()
    {
        // Arrange - a restart re-reads indexes 3 and 4 under a new handle on the same registration.
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        registry.RegisterNodeObservabilityScope("node-a", scope);

        using var outer = registry.BeginNodeScope("node-a");

        // Act
        using (var first = registry.BeginNodeScope("node-a"))
        {
            for (var i = 0; i < 5; i++)
                first.IncrementProcessed(i);
        }

        using (var second = registry.BeginNodeScope("node-a"))
        {
            for (var i = 3; i < 10; i++)
                second.IncrementProcessed(i);
        }

        // Assert
        _ = scope.Processed.Should().Be(10);
        _ = scope.Replayed.Should().Be(2);
    }

    [Fact]
    public void TryGetNodeObservabilityScope_WhileRegistered_ReturnsScopeUntilDisposed()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        registry.RegisterNodeObservabilityScope("node-a", scope);

        // Act
        var found = registry.TryGetNodeObservabilityScope("node-a", out var registered);
        var missing = registry.TryGetNodeObservabilityScope("node-b", out _);
        registry.DisposeAllNodeScopes();
        var afterDispose = registry.TryGetNodeObservabilityScope("node-a", out _);

        // Assert
        found.Should().BeTrue();
        registered.Should().BeSameAs(scope);
        missing.Should().BeFalse();
        afterDispose.Should().BeFalse();
    }

    [Fact]
    public void BeginNodeScope_GetItemCounts_ReadsThroughToRegisteredScope()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new CountingScope(new NodeItemCounts(5, 4, 1));
        registry.RegisterNodeObservabilityScope("node-a", scope);

        // Act
        using var handle = registry.BeginNodeScope("node-a");

        // Assert
        handle.GetItemCounts().Should().Be(new NodeItemCounts(5, 4, 1));
        new RecordingScope().As<IAutoObservabilityScope>().GetItemCounts().Should().Be(NodeItemCounts.Empty);
    }

    [Fact]
    public void RecordNodeFailureAndDispose_RecordsFailureAndDisposesScope()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        var expected = new InvalidOperationException("boom");
        Exception? callbackException = null;
        var callbackCount = 0;

        registry.RegisterNodeObservabilityScope(
            "node-fail",
            scope,
            (_, ex) =>
            {
                callbackException = ex;
                callbackCount++;
            });

        // Act
        registry.RecordNodeFailureAndDispose("node-fail", expected);

        // Assert
        _ = scope.RecordedFailure.Should().BeSameAs(expected);
        _ = scope.DisposeCount.Should().Be(1);
        _ = callbackException.Should().BeSameAs(expected);
        _ = callbackCount.Should().Be(1);

        // Subsequent failures should be ignored after scope removal.
        registry.RecordNodeFailureAndDispose("node-fail", new Exception("ignored"));
        _ = scope.DisposeCount.Should().Be(1);
        _ = callbackCount.Should().Be(1);
    }

    [Fact]
    public void RuntimeAnnotations_AreManagedThroughRegistry()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();

        // Act
        registry.SetRuntimeAnnotation("diag.resilience.node-1.failures", 3);
        registry.SetRuntimeAnnotation("diag.resilience.node-1.consecutive", 2);
        registry.SetRuntimeAnnotation("parallel.metrics::node-1", new object());

        // Assert runtime storage and prefix enumeration
        _ = registry.TryGetRuntimeAnnotation("diag.resilience.node-1.failures", out var failures).Should().BeTrue();
        _ = failures.Should().Be(3);

        var diagnostics = registry.EnumerateRuntimeAnnotationsWithPrefix("diag.resilience.").ToList();
        _ = diagnostics.Count.Should().Be(2);
    }

    [Fact]
    public void DisposeAllNodeScopes_DisposesEachScopeAndInvokesCallbacks()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope1 = new RecordingScope();
        var scope2 = new RecordingScope();
        var callbackCount = 0;

        registry.RegisterNodeObservabilityScope("node-1", scope1, (_, _) => callbackCount++);
        registry.RegisterNodeObservabilityScope("node-2", scope2, (_, _) => callbackCount++);

        // Act
        registry.DisposeAllNodeScopes();

        // Assert
        _ = scope1.DisposeCount.Should().Be(1);
        _ = scope2.DisposeCount.Should().Be(1);
        _ = callbackCount.Should().Be(2);
    }

    [Fact]
    public void BeginNodeScope_AfterHandleDisposed_DoesNotAllowFurtherMutationsOnStaleHandle()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        var handle = default(IAutoObservabilityScope);

        registry.RegisterNodeObservabilityScope("node-stale", scope);

        // Act
        handle = registry.BeginNodeScope("node-stale");
        handle.IncrementProcessed();
        handle.Dispose();

        // Stale handle calls should be ignored.
        handle.IncrementProcessed();
        handle.IncrementEmitted();
        handle.AddInputWait(TimeSpan.FromSeconds(1));

        // Assert
        _ = scope.Processed.Should().Be(1);
        _ = scope.Emitted.Should().Be(0);
        _ = scope.InputWaitCalls.Should().Be(0);
    }

    [Fact]
    public void DisposeNodeScope_CallbackRunsAfterScopeDispose()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        var callbackSawDispose = false;

        registry.RegisterNodeObservabilityScope(
            "node-order",
            scope,
            (_, _) => { callbackSawDispose = scope.DisposeCount == 1; });

        var handle = registry.BeginNodeScope("node-order");

        // Act
        handle.Dispose();

        // Assert
        _ = scope.DisposeCount.Should().Be(1);
        _ = callbackSawDispose.Should().BeTrue();
    }

    [Fact]
    public void BeginNodeScope_NestedHandles_KeepScopeAliveUntilOuterDisposed()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        registry.RegisterNodeObservabilityScope("node-nested", scope);

        // Act - a restart opens a second handle without the first having gone.
        var outer = registry.BeginNodeScope("node-nested");
        var inner = registry.BeginNodeScope("node-nested");

        inner.Dispose();

        // Assert - the inner handle going must not unregister or dispose the scope the outer handle still holds.
        _ = scope.DisposeCount.Should().Be(0);

        outer.Dispose();

        _ = scope.DisposeCount.Should().Be(1);
    }

    [Fact]
    public void BeginNodeScope_AfterNestedOuterDisposed_DoesNotAllowFurtherMutationsOnStaleHandle()
    {
        // Arrange
        var registry = new NodeExecutionScopeRegistry();
        var scope = new RecordingScope();
        registry.RegisterNodeObservabilityScope("node-nested-dispose", scope);

        var outer = registry.BeginNodeScope("node-nested-dispose");
        var inner = registry.BeginNodeScope("node-nested-dispose");

        outer.Dispose();
        inner.Dispose();

        // Assert - disposed exactly once, even though both handles went, and the stale handles no longer mutate.
        _ = scope.DisposeCount.Should().Be(1);

        outer.IncrementProcessed();
        inner.IncrementEmitted();
        outer.AddInputWait(TimeSpan.FromSeconds(1));

        _ = scope.Processed.Should().Be(0);
        _ = scope.Emitted.Should().Be(0);
        _ = scope.InputWaitCalls.Should().Be(0);
    }

    [Fact]
    public async Task DisposeAllNodeScopes_RacingHandleDispose_DisposesEachScopeOnce()
    {
        // Arrange
        var iterations = 10_000;
        var registry = new NodeExecutionScopeRegistry();
        var disposeCallbacks = 0;

        for (var i = 0; i < iterations; i++)
        {
            var nodeId = $"node-race-{i}";
            registry.RegisterNodeObservabilityScope(nodeId, new RecordingScope(), (_, _) => Interlocked.Increment(ref disposeCallbacks));
            var handle = registry.BeginNodeScope(nodeId);

            using var barrier = new Barrier(2);

            var disposeHandle = Task.Run(() =>
            {
                barrier.SignalAndWait();
                handle.Dispose();
            });

            var disposeAll = Task.Run(() =>
            {
                barrier.SignalAndWait();
                registry.DisposeAllNodeScopes();
            });

            await Task.WhenAll(disposeHandle, disposeAll);
        }

        // Assert - the callback fires for every registration exactly once, never twice and never zero times.
        _ = disposeCallbacks.Should().Be(iterations);
    }

    private sealed class RecordingScope : IAutoObservabilityScope
    {
        public int Processed { get; private set; }
        public int Emitted { get; private set; }
        public int DisposeCount { get; private set; }
        public int InputWaitCalls { get; private set; }
        public Exception? RecordedFailure { get; private set; }

        public void RecordItemCount(long processed, long emitted)
        {
            Processed = (int)processed;
            Emitted = (int)emitted;
        }

        public void IncrementProcessed()
        {
            Processed++;
        }

        public void IncrementEmitted()
        {
            Emitted++;
        }

        public int Replayed { get; private set; }

        public void IncrementReplayed()
        {
            Replayed++;
        }

        public void RecordFailure(Exception exception)
        {
            RecordedFailure = exception;
        }

        public Exception? GetFailureException() => RecordedFailure;

        public void AddInputWait(TimeSpan duration)
        {
            InputWaitCalls++;
        }

        public void Dispose()
        {
            DisposeCount++;
        }
    }

    private sealed class CountingScope(NodeItemCounts counts) : IAutoObservabilityScope
    {
        public void RecordItemCount(long processed, long emitted)
        {
        }

        public void IncrementProcessed()
        {
        }

        public void IncrementEmitted()
        {
        }

        public void RecordFailure(Exception exception)
        {
        }

        public Exception? GetFailureException() => null;

        public NodeItemCounts GetItemCounts() => counts;

        public void Dispose()
        {
        }
    }
}
