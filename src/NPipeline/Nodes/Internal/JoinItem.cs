using NPipeline.Execution.Lineage;

namespace NPipeline.Nodes.Internal;

/// <summary>
///     How a join holds one of its items: alone, or with the lineage it arrived with.
/// </summary>
/// <remarks>
///     Joins are generic over this so that a join retains, and pays for, nothing but the item when the run has no lineage:
///     the JIT compiles each struct's version of the join separately.
/// </remarks>
internal interface IJoinItem<T, out TSelf> where TSelf : struct, IJoinItem<T, TSelf>
{
    T Item { get; }

    /// <summary>Gets the item's lineage. Read only when the join has a <see cref="MergeLineage" /> to report to.</summary>
    MergeInput Source { get; }

    static abstract TSelf Create(T item, MergeLineage? lineage);
}

internal readonly struct UntrackedJoinItem<T>(T item) : IJoinItem<T, UntrackedJoinItem<T>>
{
    public T Item { get; } = item;

    public MergeInput Source => throw new InvalidOperationException("A join that reports lineage must track its items.");

    public static UntrackedJoinItem<T> Create(T item, MergeLineage? lineage) => new(item);
}

internal readonly struct TrackedJoinItem<T>(T item, MergeInput source) : IJoinItem<T, TrackedJoinItem<T>>
{
    public T Item { get; } = item;

    public MergeInput Source { get; } = source;

    public static TrackedJoinItem<T> Create(T item, MergeLineage? lineage) => new(item, lineage!.Current);
}
