---
title: "Branching and Merging"
description: "Send items to multiple destinations, observe streams, and merge multiple inputs."
order: 5
---

# Branching and Merging

> **Prerequisites:** [Defining Pipelines](defining-pipelines.md), [Custom Nodes](custom-nodes.md)

Pipelines are directed acyclic graphs, not just linear chains. NPipeline supports fan-out (one source, multiple downstream paths), side-channel observation (taps), and fan-in (multiple sources merging into one node).

## Fan-Out with Connect

The simplest fan-out: call `Connect` from the same source handle to multiple targets:

```csharp
public void Define(PipelineBuilder builder, PipelineContext context)
{
    var orders = builder.AddSource<OrderSource, Order>("orders");
    var analytics = builder.AddTransform<AnalyticsProcessor, Order, AnalyticsEvent>("analytics");
    var fulfillment = builder.AddTransform<FulfillmentProcessor, Order, Shipment>("fulfillment");
    var notifications = builder.AddTransform<NotificationProcessor, Order, Alert>("notify");

    builder.Connect(orders, analytics);
    builder.Connect(orders, fulfillment);
    builder.Connect(orders, notifications);
}
```

Each downstream node receives its own independent copy of the [stream](../reference/glossary.md#stream). Items flow to all branches concurrently.

### Buffering and Backpressure

Each branch has its own buffer, which holds up to 1,024 items by default. When a branch's buffer is full, the node waits for that branch to catch up, so the slowest branch sets the pace of all of them, and memory use stays bounded. Change the bound for every fan-out node, or for one node:

```csharp
using NPipeline.DataFlow.Branching;

builder.WithGlobalBranchOptions(new BranchOptions(256));     // every fan-out node
builder.WithBranchOptions(orders, new BranchOptions(64));    // this node only
builder.WithBranchOptions(orders, new BranchOptions(null));  // this node only, unbounded
```

Use an unbounded buffer when a fast branch must not wait for a slow one and you have the memory for the difference.

Some nodes can stop reading one branch while they wait for another, and a bounded buffer could then hang the run. If a fan-out node has one of the following nodes anywhere downstream, its buffers stay unbounded and the run logs a warning that names the node:

- A node with several inputs that uses `MergeType.Concatenate` or a custom merge.
- An `IJoinNode` that isn't built on NPipeline's base classes, because it might read one input to its end before the other.
- A transform with a custom execution strategy, which might read its whole input before it returns.

If you know that the branches can't get more than a certain number of items apart, set a bound on the fan-out node with `WithBranchOptions`. NPipeline always applies those options as given.

> 🔀 **Need conditional fan-out?** Use [Routing with RouteNode](routing-with-route-node.md) when items should be sent to specific named outputs based on predicates.

## Tap Nodes

A tap sends each [item](../reference/glossary.md#item) to a side-channel sink without affecting the main flow. The item passes through unchanged:

```csharp
var source = builder.AddSource<OrderSource, Order>("orders");
var auditTap = builder.AddTap<Order>(
    () => new AuditSink(logger), "audit");
var transform = builder.AddTransform<ProcessOrder, Order, Result>("process");

builder.Connect(source, auditTap);
builder.Connect(auditTap, transform);  // items continue downstream
```

Taps are useful for logging, metrics collection, or debugging without altering the pipeline's data flow. The pipeline drives the sink once over the whole stream; for example, a file sink opens its target once and writes every row instead of rewriting the file for each item. A bounded channel buffers items between the main flow and the sink.

You can chain multiple taps:

```csharp
builder.Connect(source, auditTap);
builder.Connect(auditTap, metricsTap);
builder.Connect(metricsTap, alertTap);
builder.Connect(alertTap, mainTransform);
```

## Branch Nodes

A branch executes one or more side-effect handlers for each item, then passes the item through:

```csharp
// A quick handler
var branch = builder.AddBranch<Order>(order => LogAsync(order), "log-branch");

// A handler that can take a while: pass the token on, so that it stops when the run does
var branch = builder.AddBranch<Order>((order, ct) => SendNotificationAsync(order, ct), "notify-branch");

// Several handlers, which run in parallel for each item
var branch = builder.AddBranch<Order>(new Func<Order, CancellationToken, Task>[]
{
    (order, ct) => LogAsync(order, ct),
    (order, ct) => NotifyAsync(order, ct),
    (order, ct) => UpdateMetricsAsync(order, ct),
}, "multi-branch");
```

The token is cancelled when the run is cancelled or is stopping after a failure. A handler that doesn't take one runs to its end first.

### Error Handling in Branches

Every handler runs for every item, even when another handler fails. To choose what a failure does to the item, pass `errorHandlingMode`:

```csharp
var branch = builder.AddBranch<Order>(NotifyAsync, "notify-branch", BranchErrorHandlingMode.LogAndContinue);
```

| Mode | Behavior |
|------|----------|
| `RouteToErrorHandler` (default) | The item fails with the `BranchHandlerException` of the first handler that failed. Failures of other handlers are logged. |
| `CollectAndThrow` | The item fails with an `AggregateException` that holds every handler's `BranchHandlerException`. |
| `LogAndContinue` | The failure is logged, and the item continues. |

An item that fails is handled like any failed [transform](../error-handling/index.md) item. The branch node's `ItemRetry` and `OnItemFailure` options apply, and a custom policy is asked through `DecideItemFailureAsync`. The cause of the failure decides whether it's transient, so a handler's `TimeoutException` is retried by default. If several handlers fail in `CollectAndThrow` mode, the default classifier doesn't retry the item.

An item retry runs only the handlers that failed. A node restart runs every handler again for the items in flight, so if you turn on `NodeRestart`, make handlers safe to repeat.

### Branch vs Tap

| Feature | Tap | Branch |
|---------|-----|--------|
| Side channel | Full `ISinkNode<T>` | `Func<T, Task>` or `Func<T, CancellationToken, Task>` handlers |
| Error isolation | Sink manages its own errors | Configurable via `BranchErrorHandlingMode` |
| Use when | Sending to a persistent store | Lightweight side effects |

## Fan-In: Merging Multiple Sources

### Default Merge

When multiple sources connect to the same downstream node, items are interleaved in arrival order:

```csharp
var nyse = builder.AddSource<NyseSource, Trade>("nyse");
var nasdaq = builder.AddSource<NasdaqSource, Trade>("nasdaq");
var processor = builder.AddTransform<TradeProcessor, Trade, ProcessedTrade>("process");

builder.Connect(nyse, processor);
builder.Connect(nasdaq, processor);
```

The merge reads every input concurrently. If one input fails, the node fails at once, and the other inputs are
stopped. The merge buffer is bounded (1,024 items by default), so a slow node applies backpressure to its inputs
instead of buffering them in memory. Change the bound for every fan-in node, or for one node:

```csharp
builder.WithGlobalMergeCapacity(256);          // every node with several inputs
builder.WithMergeCapacity(sink, 64);           // this node only; overrides the global value
```

Joins use the same bound for their two inputs.

All inbound streams must share a single runtime item type. When item-level lineage is enabled, the runtime item type is `LineagePacket<T>` - the merge operates on `LineagePacket<Trade>` streams and produces a merged `LineagePacket<Trade>` stream, preserving lineage context. No conversion or reflection is involved.

A mismatch between inbound stream types for a non-join node is a hard error.

### Custom Merge

For control over how streams are combined, extend `CustomMergeNode<T>`:

```csharp
public class PriorityMerge : CustomMergeNode<Trade>
{
    public override async Task<IDataStream<Trade>> MergeAsync(
        IEnumerable<IDataStream> pipes, CancellationToken ct)
    {
        // Custom merge logic - e.g., priority-based interleaving
        var typedPipes = pipes.Cast<IDataStream<Trade>>();
        return new DataStream<Trade>(
            MergeByPriorityAsync(typedPipes, ct), "priority-merged");
    }
}
```

> **Lineage note:** When item-level lineage is enabled, the streams passed to `MergeAsync` are `IDataStream<LineagePacket<Trade>>`, not `IDataStream<Trade>`. If you write a custom merge node that operates on lineage-enabled pipelines, cast to `IDataStream<LineagePacket<Trade>>` or use the non-generic `pipes` parameter and handle both cases. The simplest approach is to use the default interleave merge unless you have a specific ordering requirement.

Register the merge node as a preconfigured instance:

```csharp
var mergeNode = new PriorityMerge();
var merge = builder.AddTransform<PriorityMerge, Trade, Trade>("merge");
builder.AddPreconfiguredNodeInstance("merge", mergeNode);

builder.Connect(nyse, merge);
builder.Connect(nasdaq, merge);
```

> 📝 **Note:** For combining different types from two sources, use [Joins and Lookups](joins-and-lookups.md) instead.

## Next Steps

- [Routing with RouteNode](routing-with-route-node.md) - conditional fan-out with named route outputs
- [Joins and Lookups](joins-and-lookups.md) - combine data from different stream types
- [Batching and Windowing](batching-and-windowing.md) - group items by count or time
- [Pipeline Composition](pipeline-composition.md) - embed sub-pipelines as reusable units
