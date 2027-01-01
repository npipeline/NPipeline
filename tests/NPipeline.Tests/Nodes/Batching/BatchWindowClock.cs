using System.Threading.Channels;
using Microsoft.Extensions.Time.Testing;

namespace NPipeline.Tests.Nodes.Batching;

/// <summary>
///     A fake clock that reports each batch window as it opens. Advancing the clock only affects windows that are already
///     open, so a test waits for the window first.
/// </summary>
internal sealed class BatchWindowClock : FakeTimeProvider
{
    private static readonly TimeSpan HangGuard = TimeSpan.FromSeconds(30);

    private readonly Channel<DateTimeOffset> _windowEnds = Channel.CreateUnbounded<DateTimeOffset>();

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        var timer = base.CreateTimer(callback, state, dueTime, period);
        _ = _windowEnds.Writer.TryWrite(GetUtcNow() + dueTime);
        return timer;
    }

    /// <summary>
    ///     Waits for the next window to open.
    /// </summary>
    /// <returns>The time on this clock at which the window elapses.</returns>
    public async Task<DateTimeOffset> WaitForWindowAsync() => await _windowEnds.Reader.ReadAsync().AsTask().WaitAsync(HangGuard);
}
