using System.Runtime.CompilerServices;

namespace NPipeline.DataFlow.DataStreams;

/// <summary>
///     Data pipe that combines counting with passthrough (no branching).
///     This eliminates one layer of wrapping when no multicast is needed.
/// </summary>
internal sealed class CountingPassthroughDataStream<T> : IForwardOnlyDataStream<T>
{
    private readonly StatsCounter _counter;
    private readonly IDataStream<T> _inner;
    private readonly Action<Exception>? _onFailure;
    private bool _disposed;

    /// <param name="inner">The node's output.</param>
    /// <param name="counter">Counts the items read.</param>
    /// <param name="onFailure">Called with an exception that reading or releasing the output throws, before it propagates.</param>
    public CountingPassthroughDataStream(IDataStream<T> inner, StatsCounter counter, Action<Exception>? onFailure = null)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(counter);
        _inner = inner;
        _counter = counter;
        _onFailure = onFailure;
    }

    public string StreamName => $"Counted_{_inner.StreamName}";

    public Type GetDataType() => typeof(T);

    public IAsyncEnumerator<T> GetAsyncEnumerator(CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        return EnumerateWithCounting(cancellationToken).GetAsyncEnumerator(cancellationToken);
    }

    public async IAsyncEnumerable<object?> ToAsyncEnumerable([EnumeratorCancellation] CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);

        await foreach (var item in EnumerateWithCounting(cancellationToken).ConfigureAwait(false))
        {
            yield return item;
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
            return;

        _disposed = true;
        await _inner.DisposeAsync().ConfigureAwait(false);
    }

    private async IAsyncEnumerable<T> EnumerateWithCounting([EnumeratorCancellation] CancellationToken cancellationToken)
    {
        IAsyncEnumerator<T>? enumerator = null;

        // Counted locally and folded into the shared counter once, so the per-item path carries no
        // atomic and parallel nodes do not contend for the counter's cache line.
        var counted = 0L;

        try
        {
            while (true)
            {
                try
                {
                    enumerator ??= _inner.GetAsyncEnumerator(cancellationToken);

                    if (!await enumerator.MoveNextAsync().ConfigureAwait(false))
                        break;
                }
                catch (Exception ex)
                {
                    _onFailure?.Invoke(ex);
                    throw;
                }

                counted++;
                yield return enumerator.Current;
            }
        }
        finally
        {
            // Runs on normal completion, on an abandoned enumeration and on a thrown exception.
            _counter.Add(counted);

            if (enumerator is not null)
                await ReleaseAsync(enumerator).ConfigureAwait(false);
        }
    }

    private async ValueTask ReleaseAsync(IAsyncEnumerator<T> enumerator)
    {
        try
        {
            await enumerator.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            _onFailure?.Invoke(ex);
            throw;
        }
    }
}
