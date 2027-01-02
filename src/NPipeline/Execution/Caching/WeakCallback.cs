namespace NPipeline.Execution.Caching;

/// <summary>
///     Callbacks for a library that can keep them for longer than their owner needs. NResilience, for example, holds the
///     last policy that each thread ran, and with it the policy's listener.
/// </summary>
internal static class WeakCallback
{
    /// <summary>
    ///     Forwards to <paramref name="callback" /> without keeping it alive. The caller must hold the delegate itself, for
    ///     example in a field, for as long as it wants the calls.
    /// </summary>
    public static Action<T> Create<T>(Action<T> callback)
    {
        var target = new WeakReference<Action<T>>(callback);

        return argument =>
        {
            if (target.TryGetTarget(out var current))
                current(argument);
        };
    }
}
