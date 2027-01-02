using NPipeline.Graph;
using NPipeline.Nodes;
using NPipeline.Nodes.Internal;

namespace NPipeline.Pipeline;

/// <summary>
///     Provides extension methods for adding self-join nodes to a pipeline.
/// </summary>
public static class JoinPipelineBuilderExtensions
{
    /// <summary>
    ///     Adds a self-join node to the pipeline, allowing you to join two streams of the same item type from different sources.
    ///     This is useful when you need to join items of the same type but from different data sources, such as joining orders from
    ///     different regions or events from different time periods.
    /// </summary>
    /// <remarks>
    ///     The two sources can be the same node. For inputs of different types, derive a join from
    ///     <see cref="KeyedJoinNode{TKey, TIn1, TIn2, TOut}" />.
    /// </remarks>
    /// <typeparam name="TItem">The type of items in both input streams.</typeparam>
    /// <typeparam name="TKey">The type of the key used for joining. Must be not-null.</typeparam>
    /// <typeparam name="TOut">The type of the output items after the join.</typeparam>
    /// <param name="builder">The pipeline builder.</param>
    /// <param name="leftSource">The handle to the left source node.</param>
    /// <param name="rightSource">The handle to the right source node.</param>
    /// <param name="nodeName">The name for the join node.</param>
    /// <param name="outputFactory">
    ///     A function that creates an output item from matched left and right items.
    /// </param>
    /// <param name="leftKeySelector">A function to extract the join key from left stream items.</param>
    /// <param name="rightKeySelector">
    ///     Optional function to extract the join key from right stream items.
    ///     If null, uses the same selector as the left stream.
    /// </param>
    /// <param name="joinType">The type of join to perform. Defaults to <see cref="JoinType.Inner" />.</param>
    /// <param name="leftFallback">
    ///     Optional function to create output from unmatched left items.
    ///     Used for left outer and full outer joins. If null, uses default behavior.
    /// </param>
    /// <param name="rightFallback">
    ///     Optional function to create output from unmatched right items.
    ///     Used for right outer and full outer joins. If null, uses default behavior.
    /// </param>
    /// <param name="cardinality">
    ///     How many times a key can match. Defaults to <see cref="JoinCardinality.ManyToMany" />. See
    ///     <see cref="KeyedJoinNode{TKey, TIn1, TIn2, TOut}.Cardinality" />.
    /// </param>
    /// <param name="duplicateKeyPolicy">
    ///     What a one-to-one join does with a duplicate key. Defaults to <see cref="DuplicateKeyPolicy.Drop" />. Only valid with
    ///     <see cref="JoinCardinality.OneToOne" />.
    /// </param>
    /// <returns>A handle to the newly added join node.</returns>
    /// <exception cref="ArgumentNullException">
    ///     Thrown when <paramref name="builder" />, <paramref name="leftSource" />, <paramref name="rightSource" />,
    ///     <paramref name="nodeName" />, <paramref name="outputFactory" />, or <paramref name="leftKeySelector" /> is null.
    /// </exception>
    /// <example>
    ///     <code>
    /// // Create a pipeline with two sources of the same type
    /// var builder = new PipelineBuilder();
    ///
    /// var orders2024 = builder.AddSource(() => GetOrders(2024), "orders_2024");
    /// var orders2023 = builder.AddSource(() => GetOrders(2023), "orders_2023");
    ///
    /// // Join orders from both years by customer ID
    /// var joinedOrders = builder.AddSelfJoin(
    ///     leftSource: orders2024,
    ///     rightSource: orders2023,
    ///     nodeName: "customer_orders_join",
    ///     outputFactory: (order2024, order2023) => new
    ///     {
    ///         CustomerId = order2024.CustomerId,
    ///         Total2024 = order2024.Total,
    ///         Total2023 = order2023.Total,
    ///         Growth = order2024.Total - order2023.Total
    ///     },
    ///     leftKeySelector: order => order.CustomerId,
    ///     rightKeySelector: order => order.CustomerId,
    ///     joinType: JoinType.Inner);
    ///
    /// var sink = builder.AddSink(result => Console.WriteLine(result), "output");
    /// builder.Connect(joinedOrders, sink);
    /// </code>
    /// </example>
    public static JoinNodeHandle<TItem, TItem, TOut> AddSelfJoin<TItem, TKey, TOut>(
        this PipelineBuilder builder,
        IOutputNodeHandle<TItem> leftSource,
        IOutputNodeHandle<TItem> rightSource,
        string nodeName,
        Func<TItem, TItem, TOut> outputFactory,
        Func<TItem, TKey> leftKeySelector,
        Func<TItem, TKey>? rightKeySelector = null,
        JoinType joinType = JoinType.Inner,
        Func<TItem, TOut>? leftFallback = null,
        Func<TItem, TOut>? rightFallback = null,
        JoinCardinality cardinality = JoinCardinality.ManyToMany,
        DuplicateKeyPolicy duplicateKeyPolicy = DuplicateKeyPolicy.Drop)
        where TKey : notnull
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentNullException.ThrowIfNull(leftSource);
        ArgumentNullException.ThrowIfNull(rightSource);
        ArgumentNullException.ThrowIfNull(nodeName);
        ArgumentNullException.ThrowIfNull(outputFactory);
        ArgumentNullException.ThrowIfNull(leftKeySelector);

        var joinHandle = builder.AddJoin<SelfJoinNode<TKey, TItem, TOut>, TItem, TItem, TOut>(nodeName);

        _ = builder.AddPreconfiguredNodeInstance(joinHandle.Id,
            new SelfJoinNode<TKey, TItem, TOut>(outputFactory, leftKeySelector, rightKeySelector ?? leftKeySelector, leftFallback, rightFallback)
            {
                JoinType = joinType,
                Cardinality = cardinality,
                DuplicateKeyPolicy = duplicateKeyPolicy,
            });

        _ = builder.Connect(leftSource, joinHandle.Left).Connect(rightSource, joinHandle.Right);

        return joinHandle;
    }
}
