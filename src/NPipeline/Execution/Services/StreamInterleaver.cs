using System.Runtime.CompilerServices;

namespace NPipeline.Execution.Services;

/// <summary>
///     Merges several async streams into one, in arrival order. The first failure surfaces at once with its original
///     type and stops the other producers. Consumer exit also stops them. Buffering is bounded.
/// </summary>
/// <remarks>
///     Disposing the merged enumerator waits for every producer to stop, so each source must observe the enumerator
///     cancellation token. A source that ignores it delays disposal until its next item arrives.
/// </remarks>
internal static class StreamInterleaver
{
    public const int DefaultCapacity = 1024;

    public static IAsyncEnumerable<T> Interleave<T>(
        IReadOnlyList<IAsyncEnumerable<T>> sources,
        int? capacity,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(sources);
        return Interleave([.. sources.Select(InterleavedSource<T>.Create)], capacity, cancellationToken);
    }

    public static async IAsyncEnumerable<T> Interleave<T>(
        IReadOnlyList<InterleavedSource<T>> sources,
        int? capacity,
        [EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        if (sources.Count == 0)
            yield break;

        var buffer = new HandOffBuffer<T>(capacity is > 0 ? capacity.Value : DefaultCapacity);
        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var token = cts.Token;
        using var stop = token.UnsafeRegister(static state => ((HandOffBuffer<T>)state!).Stop(), buffer);
        var remaining = sources.Count;
        var producers = new Task[sources.Count];

        for (var i = 0; i < sources.Count; i++)
        {
            var source = sources[i];
            producers[i] = Task.Run(async () =>
            {
                try
                {
                    await source.PumpAsync(buffer, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    return; // stopped by the consumer leaving or by a failing sibling
                }
                catch (Exception ex)
                {
                    buffer.Complete(ex); // first failure wins, original type
                    cts.Cancel();        // stop the siblings
                    return;
                }

                if (Interlocked.Decrement(ref remaining) == 0)
                    buffer.Complete();
            }, CancellationToken.None);
        }

        try
        {
            T[] items = [];

            while (true)
            {
                (items, var count) = await buffer.TakeAsync(items, cancellationToken).ConfigureAwait(false);

                if (count == 0)
                    yield break;

                for (var i = 0; i < count; i++)
                {
                    var item = items[i];

                    // The array is used again, and must not keep an item alive that the consumer has finished with.
                    if (RuntimeHelpers.IsReferenceOrContainsReferences<T>())
                        items[i] = default!;

                    yield return item;
                }
            }
        }
        finally
        {
            cts.Cancel();
            try
            {
                await Task.WhenAll(producers).ConfigureAwait(false);
            }
            catch
            {
                // Failures already surfaced through the buffer.
            }
        }
    }
}

/// <summary>
///     Converts an item as it is merged. Static and implemented by a struct, so the call is resolved at compile time.
/// </summary>
internal interface IItemProjection<in TSource, out T>
{
    static abstract T Project(TSource item);
}

/// <summary>
///     One input of a <see cref="StreamInterleaver" />, which can hold items of a different type from the merged stream.
///     Converting in the producer avoids a second async iterator around each source.
/// </summary>
internal abstract class InterleavedSource<T>
{
    public static InterleavedSource<T> Create(IAsyncEnumerable<T> items) => new Projected<T, Identity>(items);

    public static InterleavedSource<T> Create<TSource, TProjection>(IAsyncEnumerable<TSource> items)
        where TProjection : struct, IItemProjection<TSource, T> =>
        new Projected<TSource, TProjection>(items);

    public abstract Task PumpAsync(HandOffBuffer<T> buffer, CancellationToken cancellationToken);

    private readonly struct Identity : IItemProjection<T, T>
    {
        public static T Project(T item) => item;
    }

    private sealed class Projected<TSource, TProjection>(IAsyncEnumerable<TSource> items) : InterleavedSource<T>
        where TProjection : struct, IItemProjection<TSource, T>
    {
        public override async Task PumpAsync(HandOffBuffer<T> buffer, CancellationToken cancellationToken)
        {
            await foreach (var item in items.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                var projected = TProjection.Project(item);

                while (!buffer.TryWrite(projected))
                {
                    await buffer.WaitForSpaceAsync().ConfigureAwait(false);
                    cancellationToken.ThrowIfCancellationRequested();
                }
            }
        }
    }
}
