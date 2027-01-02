---
title: "Joins and Lookups"
description: "Combine data from multiple streams using keyed joins, time-windowed joins, and lookups."
order: 7
---

# Joins and Lookups

> **Prerequisites:** [Defining Pipelines](defining-pipelines.md), [Key Concepts](../getting-started/key-concepts.md)

When a pipeline has multiple data sources, you often need to combine them. NPipeline provides three patterns: keyed joins, time-windowed joins, and lookups.

## Keyed Joins

A keyed join matches items from two streams by a shared key value. Define a join node by extending `KeyedJoinNode` and marking key properties with `[KeySelector]`:

```csharp
[KeySelector(typeof(Order), nameof(Order.CustomerId))]
[KeySelector(typeof(Customer), nameof(Customer.CustomerId))]
public class OrderCustomerJoin : KeyedJoinNode<int, Order, Customer, OrderWithCustomer>
{
    public override OrderWithCustomer CreateOutput(Order order, Customer customer)
        => new(order, customer);

    public override OrderWithCustomer CreateOutputFromLeft(Order order)
        => new(order, Customer: null); // For outer joins
}
```

Register and connect:

```csharp
var orders = builder.AddSource<OrderSource, Order>("orders");
var customers = builder.AddSource<CustomerSource, Customer>("customers");
var join = builder.AddJoin<OrderCustomerJoin, Order, Customer, OrderWithCustomer>("join");
var sink = builder.AddSink<ResultSink, OrderWithCustomer>("results");

builder.Connect(orders, join.Left);
builder.Connect(customers, join.Right);
builder.Connect(join, sink);
```

`join.Left` and `join.Right` are typed, so connecting a source to the wrong input is a compile-time error. When the two inputs have different types, you can also write `builder.Connect(orders, join)`, and NPipeline picks the input that the type fits.

### Join Types

Set the `JoinType` property to control matching behavior:

| Type | Behavior | Unmatched Items |
|------|----------|-----------------|
| `Inner` (default) | Emit only when both sides match | Discarded |
| `LeftOuter` | Emit all left items; match right when available | Left items call `CreateOutputFromLeft` |
| `RightOuter` | Emit all right items; match left when available | Right items call `CreateOutputFromRight` |
| `FullOuter` | Emit all items from both sides | Both fallback methods called |

Each item is paired with every item on the other side that shares its key. For example, one customer and three orders with the same `CustomerId` produce three outputs. Many-to-many keys produce every pairing. Outer joins call the fallback methods only for items that never matched anything.

A **null** key never matches anything (as in SQL). An outer join still emits the row, through its side's fallback method; an inner join discards it.

A join ignores null items, whatever the join type.

### Two Inputs of the Same Type

A join knows each item by the input it arrives on, so both inputs can have the same type. If they also share a key, one `[KeySelector]` that names the type serves both. To give each input its own key, name the side instead of the type:

```csharp
[KeySelector(JoinInputSide.Left, nameof(Employee.ManagerId))]
[KeySelector(JoinInputSide.Right, nameof(Employee.Id))]
public class ManagerJoin : KeyedJoinNode<int, Employee, Employee, Report>
{
    public override Report CreateOutput(Employee employee, Employee manager)
        => new(employee, manager);
}
```

Connect the sources to `join.Left` and `join.Right`. The shorter `builder.Connect(source, join)` doesn't compile for this join, because the type alone doesn't say which input it means. To write the join as lambdas instead of a class, use [`AddSelfJoin`](#self-joins).

### Memory Limits

A keyed join can't know whether another item with the same key will arrive later, so it keeps every item from both inputs in memory until the input streams end. This applies to every join type, including `Inner`. Set `MaxCapacity` to limit how many items each input retains:

```csharp
public class MyJoin : KeyedJoinNode<int, Order, Customer, Result>
{
    public MyJoin() { MaxCapacity = 10_000; }
}
```

When an input reaches capacity, its new items are still matched against the items already retained from the other input, but aren't retained themselves. As a result, they can't match items that arrive later. If an item that isn't retained also matched nothing, and the join type keeps its side (for example, a left item in a `LeftOuter` join), the join emits it immediately as unmatched. Otherwise, the join discards it.

### One-to-One Joins

Many joins pair each key exactly once: an order with its payment, a request with its response, a record with its correction. For these, set `Cardinality` to `JoinCardinality.OneToOne`. When an item finds its match on the other input, the join emits the pair and releases both items, so it holds only the items still waiting for a match:

```csharp
public class OrderPaymentJoin : KeyedJoinNode<string, Order, Payment, PaidOrder>
{
    public OrderPaymentJoin()
    {
        Cardinality = JoinCardinality.OneToOne;
        DuplicateKeyPolicy = DuplicateKeyPolicy.DeadLetter;
        JoinType = JoinType.LeftOuter; // Emit orders that were never paid
    }

    // CreateOutput and CreateOutputFromLeft as usual
}
```

A one-to-one join treats a second item with the same key as a duplicate, which is a data-quality problem rather than another match. An item is a duplicate when its key has already matched, or when its own input already has an item waiting for that key. The first item to arrive wins. `DuplicateKeyPolicy` decides what happens to the duplicate:

| Policy | Duplicate |
|--------|-----------|
| `Drop` (default) | Discarded. |
| `DeadLetter` | Sent to the pipeline's dead-letter sink, with a `DuplicateJoinKeyException` ([NP0426](../reference/error-codes.md)) that names the key and the input. If no dead-letter sink is configured, the join fails before it reads any item ([NP0424](../reference/error-codes.md)). |
| `EmitAsUnmatched` | Emitted as unmatched if the join type preserves its input (for example, a left item in a `LeftOuter` join). Otherwise discarded. |

Null keys and `MaxCapacity` work the same way as in a many-to-many join. Setting `DuplicateKeyPolicy` or `MaxMatchedKeys` on a many-to-many join fails the join when it starts ([NP0427](../reference/error-codes.md)).

To recognize duplicates, the join remembers every key that has matched, so that set grows with the number of distinct keys. Set `MaxMatchedKeys` to cap it. When the cap is reached, the join forgets the oldest key. A duplicate of a forgotten key is treated as a new item: the join retains it, and it can match or be emitted as unmatched.

| Cardinality | Memory held |
|-------------|-------------|
| `ManyToMany` (default) | Every item from both inputs, until the inputs end |
| `OneToOne` | Items waiting for a match, plus the keys that have matched (at most `MaxMatchedKeys`) |

For an unbounded stream, prefer a [time-windowed join](#time-windowed-joins), whose windows bound what it retains. If one input is reference data, an [in-memory lookup](#in-memory-lookups) doesn't buffer the stream.

## Time-Windowed Joins

For streams where items arrive over time and should be matched within a time window, use `TimeWindowedJoinNode`:

```csharp
public class TradeSettlementJoin
    : TimeWindowedJoinNode<string, Trade, Settlement, MatchedTrade>
{
    public TradeSettlementJoin() : base(
        WindowAssigner.Tumbling(TimeSpan.FromMinutes(5)),
        timestampExtractor1: trade => trade.ExecutedAt,
        timestampExtractor2: settlement => settlement.SettledAt,
        maxOutOfOrderness: TimeSpan.FromMinutes(2))
    { }

    public override MatchedTrade CreateOutput(Trade trade, Settlement settlement)
        => new(trade, settlement);
}
```

Within a window, time-windowed joins pair items the same way keyed joins do. They use [watermarks](../reference/glossary.md#watermark) to close expired windows and release memory. For outer joins, the unmatched items in a window are emitted when that window closes.

Watermarks are computed from the **same event time** used to assign windows: the corresponding `timestampExtractor`, or the item's `ITimestamped.Timestamp` when there is no extractor, or arrival time when neither is available. Historical, replayed or back-filled data therefore joins correctly.

The join's watermark advances only when both inputs produce an item. It follows the slower input to prevent faster inputs from prematurely evicting windows from the slower stream. An input that never produces holds all state until the end of the stream.

Items arriving after their window closes are dropped and counted in the `LateItemsDropped` property. Outer joins emit such an item at once as unmatched when its side is preserved by the join type.

Windows are evaluated independently: an item that lives in several sliding windows participates in each of them. A pair is emitted once per shared window, and a left-outer join can emit an item as unmatched from one window even though it matched in another (per-window semantics, as in Flink).

## In-Memory Lookups

For enriching items from a static dictionary, use the lambda-based `AddInMemoryLookup`:

```csharp
var categories = new Dictionary<int, string>
{
    [1] = "Electronics", [2] = "Clothing", [3] = "Food"
};

var lookup = builder.AddInMemoryLookup<Product, int, string, EnrichedProduct>(
    "category-lookup",
    lookupData: categories,
    keyExtractor: product => product.CategoryId,
    outputCreator: (product, categoryName) =>
        new EnrichedProduct(product, categoryName ?? "Unknown"));

builder.Connect(source, lookup);
```

When the key is missing, the looked-up value is `null`. If the dictionary holds a value type, `null` isn't available, so
the function also receives whether the key was found:

```csharp
var lookup = builder.AddInMemoryLookup<Product, int, decimal, PricedProduct>(
    "price-lookup",
    lookupData: prices,
    keyExtractor: product => product.Id,
    outputCreator: (product, found, price) =>
        new PricedProduct(product, found ? price : null));
```

### Custom Lookup Nodes

For dynamic lookups (database, API), extend `LookupNode`. `LookupAsync` returns a `ValueTask`, so a lookup that
completes synchronously, such as a cache hit, costs no allocation:

```csharp
public class CustomerLookup : LookupNode<Order, int, Customer, EnrichedOrder>
{
    protected override int ExtractKey(Order input, PipelineContext context)
        => input.CustomerId;

    protected override async ValueTask<Customer?> LookupAsync(
        int key, PipelineContext context, CancellationToken ct)
        => await _db.FindCustomerAsync(key, ct);

    protected override EnrichedOrder CreateOutput(
        Order input, Customer? customer, PipelineContext context)
        => new(input, customer);
}
```

To look up a value type, use its nullable form as `TValue`, such as `LookupNode<Order, int, decimal?, PricedOrder>`.
Otherwise, a missing value looks the same as a stored default.

## Choosing the Right Pattern

| Pattern | Use When |
|---------|----------|
| Keyed Join | Two live streams, match by key, both streams are finite or bounded |
| Keyed Join (`OneToOne`) | Two live streams where each key occurs once per side, such as orders and payments |
| Time-Windowed Join | Two live streams, match by key within a time window, continuous processing |
| In-Memory Lookup | One live stream + one static reference dataset |
| Custom Lookup | One live stream + dynamic lookups (DB, API) per item |

A join reads both of its inputs concurrently, so an unbounded live input on one side does not starve the other. A consequence is that the order in which items from the two sides reach the join is not deterministic: pairing and output content are deterministic, but the order of join output across the two inputs is not.

## Self-Joins

To join two streams of the same type without writing a class, use `AddSelfJoin`. It adds the join and connects both sources:

```csharp
var matched = builder.AddSelfJoin(
    requests, responses, "match-events",
    outputFactory: (request, response) => new MatchedEvent(request, response),
    leftKeySelector: e => e.CorrelationId);

builder.Connect(matched, sink);
```

To join a stream with itself, pass the same node as both sources. Set `rightKeySelector` when the right input has a different key:

```csharp
var reports = builder.AddSelfJoin(
    employees, employees, "managers",
    outputFactory: (employee, manager) => new Report(employee, manager),
    leftKeySelector: employee => employee.ManagerId,
    rightKeySelector: manager => manager.Id);
```

For an outer join, set `joinType` and the `leftFallback` and `rightFallback` functions that build the output for unmatched items. For a [one-to-one join](#one-to-one-joins), set `cardinality` and `duplicateKeyPolicy`.

## Custom Joins

When neither base class fits, implement `IJoinNode<TIn1, TIn2, TOut>`. `JoinAsync` receives both inputs as typed streams. For example, this join loads its right input into memory and then streams the left input past it:

```csharp
public sealed class PriceJoin : IJoinNode<Order, Price, PricedOrder>
{
    public async IAsyncEnumerable<PricedOrder> JoinAsync(
        IAsyncEnumerable<Order> left,
        IAsyncEnumerable<Price> right,
        PipelineContext context,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var prices = new Dictionary<string, Price>();

        await foreach (var price in right.WithCancellation(cancellationToken))
            prices[price.Sku] = price;

        await foreach (var order in left.WithCancellation(cancellationToken))
            yield return new PricedOrder(order, prices.GetValueOrDefault(order.Sku));
    }

    public ValueTask DisposeAsync() => ValueTask.CompletedTask;
}
```

Reading one input to its end first is safe only when that input ends. If both inputs can be live, read them together with `JoinInput.Interleave`, which returns the items of both in the order they arrive:

```csharp
await foreach (var input in JoinInput.Interleave(left, right, cancellationToken: cancellationToken))
{
    if (input.Side == JoinInputSide.Left)
        HandleOrder(input.Left!);
    else
        HandlePrice(input.Right!);
}
```

NPipeline can't tell the order in which a custom join reads its inputs, which affects fan-out nodes upstream of it. See [Buffering and backpressure](branching-and-merging.md#buffering-and-backpressure).

## Next Steps

- [Aggregation](aggregation.md) - compute metrics over windowed data
- [Batching and Windowing](batching-and-windowing.md) - window types and watermarks
- [Branching and Merging](branching-and-merging.md) - fan-out and merge patterns
