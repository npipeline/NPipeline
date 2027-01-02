namespace NPipeline.Nodes.Internal;

/// <summary>
///     A keyed join of two streams of the same type, built from delegates by <c>AddSelfJoin</c>.
/// </summary>
/// <typeparam name="TKey">The type of the key used for joining. Must be not-null.</typeparam>
/// <typeparam name="TItem">The type of the items on both inputs.</typeparam>
/// <typeparam name="TOut">The type of the output data after the join.</typeparam>
internal sealed class SelfJoinNode<TKey, TItem, TOut>(
    Func<TItem, TItem, TOut> outputFactory,
    Func<TItem, TKey> leftKeySelector,
    Func<TItem, TKey> rightKeySelector,
    Func<TItem, TOut>? leftFallback,
    Func<TItem, TOut>? rightFallback) : KeyedJoinNode<TKey, TItem, TItem, TOut>
    where TKey : notnull
{
    public override TOut CreateOutput(TItem item1, TItem item2) => outputFactory(item1, item2);

    public override TOut CreateOutputFromLeft(TItem item1) =>
        leftFallback is null
            ? base.CreateOutputFromLeft(item1)
            : leftFallback(item1);

    public override TOut CreateOutputFromRight(TItem item2) =>
        rightFallback is null
            ? base.CreateOutputFromRight(item2)
            : rightFallback(item2);

    private protected override (Func<TItem, TKey> GetKey1, Func<TItem, TKey> GetKey2) ResolveKeySelectors() => (leftKeySelector, rightKeySelector);
}
