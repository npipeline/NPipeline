using System.Collections.Concurrent;

namespace NPipeline.Execution.Caching;

/// <summary>
///     Process-wide caches keyed on user types. A type from a collectible <see cref="System.Runtime.Loader.AssemblyLoadContext" />
///     is never cached: a static cache entry would keep its assembly loaded for the life of the process.
/// </summary>
/// <remarks>
///     Building the value can pin the assembly too. On .NET 8 and .NET 9, <c>Expression.Call</c> keeps every method whose
///     declaring type is not collectible in a static cache, including a generic method closed over a collectible type.
///     Forward to such a method with <c>MethodInfo.CreateDelegate</c> instead of an expression.
///     <para>
///         A collectible type's value is built on every lookup. For a lookup per item, use a
///         <see cref="System.Runtime.CompilerServices.ConditionalWeakTable{TKey,TValue}" /> instead, keyed by the user's
///         type or member. If the host keeps the key alive, a value that refers to a plugin stays alive with it.
///     </para>
/// </remarks>
internal static class CollectibleAwareCache
{
    private static volatile bool s_bypass;

    /// <summary>
    ///     When true, every lookup builds a fresh value, as before the caches existed. Benchmark-only: it measures what
    ///     the caches save. Never set in production.
    /// </summary>
    internal static bool Bypass
    {
        get => s_bypass;
        set => s_bypass = value;
    }

    /// <summary>Whether a cache entry that holds <paramref name="callback" /> would keep a collectible assembly loaded.</summary>
    public static bool IsCollectible(Delegate? callback) =>
        callback is not null && (callback.Method.IsCollectible || callback.Target?.GetType().IsCollectible == true);

    public static TValue GetOrAdd<TKey, TValue>(ConcurrentDictionary<TKey, TValue> cache, TKey key, bool collectible, Func<TKey, TValue> factory)
        where TKey : notnull =>
        collectible || s_bypass
            ? factory(key)
            : cache.GetOrAdd(key, factory);

    public static TValue GetOrAdd<TKey, TValue, TArg>(
        ConcurrentDictionary<TKey, TValue> cache,
        TKey key,
        bool collectible,
        Func<TKey, TArg, TValue> factory,
        TArg factoryArgument)
        where TKey : notnull =>
        collectible || s_bypass
            ? factory(key, factoryArgument)
            : cache.GetOrAdd(key, factory, factoryArgument);
}
