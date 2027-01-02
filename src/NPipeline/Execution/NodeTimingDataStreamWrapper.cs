using System.Collections.Concurrent;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Observability;

namespace NPipeline.Execution;

/// <summary>
///     Wraps input streams to attribute MoveNextAsync await time to node-local input wait.
/// </summary>
public static class NodeTimingDataStreamWrapper
{
    private static readonly ConcurrentDictionary<Type, Func<IDataStream, IAutoObservabilityScope, IDataStream>> WrapInputWaitDelegates = new();

    /// <summary>
    ///     Wraps an untyped input stream with input-wait timing attribution.
    /// </summary>
    public static IDataStream WrapInputWait(IDataStream input, IAutoObservabilityScope scope)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(scope);

        if (ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope))
            return input;

        var dataType = input.GetDataType();
        var wrap = CollectibleAwareCache.GetOrAdd(WrapInputWaitDelegates, dataType, dataType.IsCollectible, static t => BuildWrapInputWaitDelegate(t));
        return wrap(input, scope);
    }

    /// <summary>
    ///     Wraps a typed input stream with input-wait timing attribution.
    /// </summary>
    public static IDataStream<T> WrapInputWait<T>(IDataStream<T> input, IAutoObservabilityScope scope)
    {
        ArgumentNullException.ThrowIfNull(input);
        ArgumentNullException.ThrowIfNull(scope);

        if (ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope))
            return input;

        return new DataStream<T>(EnumerateWithInputWait(input, scope), input.StreamName);
    }

    /// <summary>
    ///     Measures the time a node spends waiting for one input.
    /// </summary>
    internal static IAsyncEnumerable<T> MeasureInputWait<T>(IAsyncEnumerable<T> input, IAutoObservabilityScope scope) =>
        ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope)
            ? input
            : EnumerateWithInputWait(input, scope);

    /// <summary>
    ///     Measures the time a node spends waiting for either of two inputs. Waits that overlap are counted once.
    /// </summary>
    internal static (IAsyncEnumerable<T1> First, IAsyncEnumerable<T2> Second) MeasureInputWait<T1, T2>(
        IAsyncEnumerable<T1> first,
        IAsyncEnumerable<T2> second,
        IAutoObservabilityScope scope)
    {
        if (ReferenceEquals(scope, NodeExecutionScopeRegistry.NullScope))
            return (first, second);

        var wait = new OverlappingWait(scope);
        return (EnumerateWithOverlappingWait(first, wait), EnumerateWithOverlappingWait(second, wait));
    }

    private static Func<IDataStream, IAutoObservabilityScope, IDataStream> BuildWrapInputWaitDelegate(Type dataType) =>
        typeof(NodeTimingDataStreamWrapper)
            .GetMethod(nameof(WrapInputWaitGeneric), BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(dataType)
            .CreateDelegate<Func<IDataStream, IAutoObservabilityScope, IDataStream>>();

    private static IDataStream WrapInputWaitGeneric<T>(IDataStream input, IAutoObservabilityScope scope) => WrapInputWait((IDataStream<T>)input, scope);

    private static async IAsyncEnumerable<T> EnumerateWithInputWait<T>(
        IAsyncEnumerable<T> input,
        IAutoObservabilityScope scope,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
#pragma warning disable CA2007

        // CA2007 false positive: the enumerator comes from a ConfigureAwait(false) sequence, so its
        // MoveNextAsync and DisposeAsync already return configured awaitables - the analyzer only
        // recognises ConfigureAwait applied directly to the await using expression.
        await using var enumerator = input.WithCancellation(cancellationToken).ConfigureAwait(false).GetAsyncEnumerator();
#pragma warning restore CA2007

        while (true)
        {
            var waitStart = Stopwatch.GetTimestamp();
            bool hasNext;

            try
            {
                hasNext = await enumerator.MoveNextAsync();
            }
            finally
            {
                scope.AddInputWait(Stopwatch.GetElapsedTime(waitStart));
            }

            if (!hasNext)
                yield break;

            yield return enumerator.Current;
        }
    }

    private static async IAsyncEnumerable<T> EnumerateWithOverlappingWait<T>(
        IAsyncEnumerable<T> input,
        OverlappingWait wait,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
#pragma warning disable CA2007 // As above
        await using var enumerator = input.WithCancellation(cancellationToken).ConfigureAwait(false).GetAsyncEnumerator();
#pragma warning restore CA2007

        while (true)
        {
            bool hasNext;
            wait.Begin();

            try
            {
                hasNext = await enumerator.MoveNextAsync();
            }
            finally
            {
                wait.End();
            }

            if (!hasNext)
                yield break;

            yield return enumerator.Current;
        }
    }

    private sealed class OverlappingWait(IAutoObservabilityScope scope)
    {
        private readonly object _gate = new();
        private int _pending;
        private long _start;

        public void Begin()
        {
            lock (_gate)
            {
                if (_pending++ == 0)
                    _start = Stopwatch.GetTimestamp();
            }
        }

        public void End()
        {
            lock (_gate)
            {
                if (--_pending == 0)
                    scope.AddInputWait(Stopwatch.GetElapsedTime(_start));
            }
        }
    }
}
