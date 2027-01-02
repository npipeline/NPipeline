using System.Runtime.ExceptionServices;
using System.Threading.Tasks.Sources;

namespace NPipeline.Execution.Services;

/// <summary>
///     A bounded buffer between several producers and one consumer. The consumer takes everything that is waiting in one
///     step, so it locks once for each batch rather than once for each item, and an item never waits for a batch to fill.
/// </summary>
/// <remarks>
///     There are two arrays: producers fill one while the consumer reads the other, and the consumer swaps them when it has
///     read its own. Each holds up to half the capacity, so together they never exceed it.
/// </remarks>
internal sealed class HandOffBuffer<T> : IValueTaskSource<bool>
{
    private const int InitialLength = 16;

    private readonly int _capacity;
    private readonly object _gate = new();
    private readonly int _maxIncoming;
    private bool _completed;
    private bool _consumerWaiting;
    private ManualResetValueTaskSourceCore<bool> _consumerSignal = new() { RunContinuationsAsynchronously = true };
    private ExceptionDispatchInfo? _error;
    private T[] _incoming = [];
    private int _incomingCount;
    private int _outgoingCount;
    private TaskCompletionSource? _space;
    private bool _stopped;

    public HandOffBuffer(int capacity)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(capacity);
        _capacity = capacity;
        _maxIncoming = capacity - capacity / 2;
    }

    private bool HasSpace => _incomingCount < _maxIncoming && _incomingCount + _outgoingCount < _capacity;

    /// <summary>
    ///     Adds an item, or returns false when the buffer is full. Then call <see cref="WaitForSpaceAsync" /> and try again.
    /// </summary>
    public bool TryWrite(T item)
    {
        bool wakeConsumer;

        lock (_gate)
        {
            if (!HasSpace)
                return false;

            if (_incomingCount == _incoming.Length)
                Array.Resize(ref _incoming, Math.Min(Math.Max(_incoming.Length * 2, InitialLength), _maxIncoming));

            _incoming[_incomingCount++] = item;
            wakeConsumer = _consumerWaiting;
            _consumerWaiting = false;
        }

        if (wakeConsumer)
            _consumerSignal.SetResult(true);

        return true;
    }

    /// <summary>
    ///     Completes when there may be space, or when the buffer was stopped.
    /// </summary>
    public Task WaitForSpaceAsync()
    {
        lock (_gate)
        {
            if (HasSpace || _stopped)
                return Task.CompletedTask;

            _space ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            return _space.Task;
        }
    }

    /// <summary>
    ///     Ends the stream once the items already added are read. Only the first call has an effect.
    /// </summary>
    public void Complete(Exception? error = null)
    {
        bool wakeConsumer;

        lock (_gate)
        {
            if (_completed)
                return;

            _completed = true;
            _error = error is null ? null : ExceptionDispatchInfo.Capture(error);
            wakeConsumer = _consumerWaiting;
            _consumerWaiting = false;
        }

        if (wakeConsumer)
            _consumerSignal.SetResult(true);
    }

    /// <summary>
    ///     Wakes everything that is waiting, so that it notices a cancelled token.
    /// </summary>
    public void Stop()
    {
        TaskCompletionSource? space;
        bool wakeConsumer;

        lock (_gate)
        {
            _stopped = true;
            (space, _space) = (_space, null);
            wakeConsumer = _consumerWaiting;
            _consumerWaiting = false;
        }

        space?.SetResult();

        if (wakeConsumer)
            _consumerSignal.SetResult(true);
    }

    /// <summary>
    ///     Takes every waiting item, or none when the stream has ended. Hand back the previous batch to reuse its array.
    /// </summary>
    public async ValueTask<(T[] Items, int Count)> TakeAsync(T[] previous, CancellationToken cancellationToken)
    {
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            TaskCompletionSource? space;
            ValueTask<bool> signal = default;
            (T[] Items, int Count)? batch = null;

            lock (_gate)
            {
                if (_incomingCount > 0)
                {
                    batch = (_incoming, _incomingCount);
                    (_incoming, _incomingCount, _outgoingCount) = (previous, 0, _incomingCount);
                }
                else
                {
                    _outgoingCount = 0;

                    if (_completed)
                    {
                        _error?.Throw();
                        return (previous, 0);
                    }

                    _consumerSignal.Reset();
                    _consumerWaiting = true;
                    signal = new ValueTask<bool>(this, _consumerSignal.Version);
                }

                (space, _space) = (_space, null);
            }

            space?.SetResult();

            if (batch is { } taken)
                return taken;

            _ = await signal.ConfigureAwait(false);
        }
    }

    bool IValueTaskSource<bool>.GetResult(short token) => _consumerSignal.GetResult(token);

    ValueTaskSourceStatus IValueTaskSource<bool>.GetStatus(short token) => _consumerSignal.GetStatus(token);

    void IValueTaskSource<bool>.OnCompleted(Action<object?> continuation, object? state, short token, ValueTaskSourceOnCompletedFlags flags) =>
        _consumerSignal.OnCompleted(continuation, state, token, flags);
}
