---
title: "Composition"
description: "Build hierarchical pipelines by treating entire pipelines as transform nodes."
order: 4
---

# Composition

The `NPipeline.Extensions.Composition` package lets you treat an entire pipeline as a single transform node within a parent pipeline. This enables modular, hierarchical pipeline architectures where complex logic is encapsulated in reusable sub-pipelines.

## Installation

```bash
dotnet add package NPipeline.Extensions.Composition
```

## Quick Start

```csharp
// Parent pipeline
public class OrderPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddSource(CsvConnector.Source<RawOrder>(uri), "source");
        var enrich = builder.AddComposite<RawOrder, EnrichedOrder, EnrichmentPipeline>("enrich");
        var sink = builder.AddSink(CsvConnector.Sink<EnrichedOrder>(outUri), "sink");

        builder.Connect(source, enrich);
        builder.Connect(enrich, sink);
    }
}

// Sub-pipeline (runs once per input item)
public class EnrichmentPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var input = builder.AddCompositeInput<RawOrder>("input");
        var transform = builder.AddTransform<EnrichNode, RawOrder, EnrichedOrder>("enrich");
        var output = builder.AddCompositeOutput<EnrichedOrder>("output");

        builder.Connect(input, transform);
        builder.Connect(transform, output);
    }
}
```

## Key Types

### CompositeTransformNode\<TIn, TOut, TDefinition>

The core type - wraps a sub-pipeline as a `TransformNode<TIn, TOut>`. For each input item, it:

1. Creates an isolated child `PipelineContext`
2. Passes the input via `PipelineInputSource<TIn>`
3. Runs the sub-pipeline
4. Returns the output via `PipelineOutputSink<TOut>`

### PipelineInputSource\<T> / PipelineOutputSink\<T>

Special source/sink nodes used inside sub-pipelines. `PipelineInputSource<T>` reads the item passed from the parent. `PipelineOutputSink<T>` captures the result for the parent to collect.

### Node Kinds

| Kind | Description |
|------|-------------|
| `Composite` | The composite transform node in the parent pipeline |
| `CompositeInput` | Source node inside the sub-pipeline that receives parent input |
| `CompositeOutput` | Sink node inside the sub-pipeline that sends output to parent |

## Builder Extensions

```csharp
// Add composite node (using default context config)
builder.AddComposite<TIn, TOut, TDefinition>(name?, contextConfig?, serviceProvider?)

// Add composite node (configure context inline)
builder.AddComposite<TIn, TOut, TDefinition>(configureContext, name?, serviceProvider?)

// Inside sub-pipeline definitions
builder.AddCompositeInput<T>(name?)     // source that receives parent input
builder.AddCompositeOutput<T>(name?)    // sink that sends output to parent
```

## Context Inheritance

`CompositeContextConfiguration` controls what the child pipeline inherits from its parent. By default, sub-pipelines are **fully isolated** - they share observability but not data.

### Context Components

| Component | Content | Inherited by Default |
|-----------|---------|---------------------|
| **Parameters** | Configuration values, connection strings, processing settings | No |
| **Items** | Request-scoped state, temporary data, service instances | No |
| **Properties** | Metadata, environment settings, feature flags | No |
| **Run Identity** | Pipeline run tracking | Yes |
| **Lineage Sink** | Lineage tracking | Yes |
| **Execution Observer** | Metrics collection | Yes |
| **Dead Letter Decorator** | Error routing | Yes |

### Configuration Properties

| Property | Default | Description |
|----------|---------|-------------|
| `InheritParentParameters` | `false` | Pass parent parameters to child |
| `InheritParentItems` | `false` | Share parent context items |
| `InheritParentProperties` | `false` | Copy parent context properties |
| `InheritRunIdentity` | `true` | Share run identity |
| `InheritLineageSink` | `true` | Share lineage sink |
| `InheritExecutionObserver` | `true` | Share execution observer |
| `InheritDeadLetterDecorator` | `true` | Share dead letter sink |

### Presets

```csharp
// Default - inherits observability only (recommended)
builder.AddComposite<TIn, TOut, TDef>(
    contextConfiguration: CompositeContextConfiguration.Default);

// Inherit everything
builder.AddComposite<TIn, TOut, TDef>(
    contextConfiguration: CompositeContextConfiguration.InheritAll);

// Custom - selective inheritance
builder.AddComposite<TIn, TOut, TDef>(config =>
{
    config.InheritParentParameters = true;   // pass config down
    config.InheritParentItems = false;       // isolate state
});
```

### Isolation Guarantees

- The **parent context is never modified** by sub-pipeline execution
- When inheritance is enabled, the child receives **copies** - changes to child context don't affect the parent
- Context copying occurs at sub-pipeline creation time (before execution)

### Common Patterns

**Configuration inheritance** - pass connection strings and settings:

```csharp
config.InheritParentParameters = true;
```

**Isolated testing** - test sub-pipelines independently with no shared state:

```csharp
CompositeContextConfiguration.Default  // no data inheritance
```

## Error Handling

Errors in sub-pipelines follow NPipeline's standard model:

### Error Propagation

```
Sub-Pipeline Error → CompositeTransformNode → Parent Pipeline Error Handler
```

Unhandled exceptions in a sub-pipeline propagate to the composite node in the parent, which then follows the parent's error handling strategy (resilience policy, dead-letter, etc.).

### Identify the Node That Failed

If a sub-pipeline's failure ends the parent run, the parent throws the sub-pipeline's `NodeExecutionException` unchanged. Its `NodeId` names a node in the sub-pipeline, and its `PipelineId` is the ID of that run of the sub-pipeline:

```csharp
try
{
    await runner.RunAsync<OrderPipeline>(context);
}
catch (NodeExecutionException ex) when (ex.PipelineId != context.RunIdentity.PipelineId)
{
    logger.LogError(ex, "Node {NodeId} failed in a sub-pipeline", ex.NodeId);
}
```

If the composite node retried the item and ran out of attempts, `NodeId` names the composite node instead, because its retries are what ended the run. The sub-pipeline's `NodeExecutionException` is further down the `InnerException` chain.

In the parent run, the composite node has the status `NodeExecutionStatus.Failed` in both cases. For dead-lettered items, see [The DeadLetterEnvelope](../error-handling/dead-letter-queues.md#the-deadletterenvelope).

### How Resilience Applies to Composite Nodes

A composite node is a transform node that runs a complete sub-pipeline for each input item. Resilience works at two separate levels:

- **Inside the sub-pipeline:** The sub-pipeline's own builder sets its resilience options, policy, and dead-letter sink. It doesn't inherit the parent's `WithResilience` options or resilience policy. Its transforms start from the sub-pipeline's own optimization profile. Under the `Default` profile, they retry transient item failures three times unless you change that.
- **On the composite node:** The parent treats each sub-pipeline run as one item attempt. Item retry (L1) on the composite node runs the whole sub-pipeline again for that item, and node restart (L2) runs it again for each item that it replays.

When a sub-pipeline's retries run out, it throws `RetryExhaustedException`. `RetryClassifier.Default` classifies that exception as permanent, so the parent's default item retry doesn't multiply the sub-pipeline's attempts. A transient failure that the sub-pipeline doesn't retry reaches the parent as transient, because the classifier looks through `NodeExecutionException` and `PipelineExecutionException`.

By default, the sub-pipeline uses its parent's dead-letter sink, unless you add one in its definition. To stop it from inheriting the sink, set `InheritDeadLetterDecorator = false` in its `CompositeContextConfiguration`. If a sub-pipeline node dead-letters an item without a sink, the run fails with `DeadLetterSinkNotConfiguredException` (NP0424).

### Strategies

**Catch in sub-pipeline** - handle expected errors internally:

```csharp
// Sub-pipeline with its own retry settings
public class EnrichmentPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var input = builder.AddCompositeInput<RawOrder>();
        var enrich = builder.AddTransform<EnrichNode, RawOrder, EnrichedOrder>();
        var output = builder.AddCompositeOutput<EnrichedOrder>();

        builder.Connect(input, enrich);
        builder.Connect(enrich, output);

        // Retry transient API failures within the sub-pipeline
        builder.WithResilience(enrich, o => o with
        {
            ItemRetry = ItemRetryOptions.Default with { MaxRetries = 5 },
        });
    }
}
```

**Let errors propagate** - parent handles all errors:

```csharp
// Parent pipeline retries the whole sub-pipeline for an item, then dead-letters the item
var compositeNode = builder.AddComposite<RawOrder, EnrichedOrder, EnrichmentPipeline>("enrich");

var parentPolicy = ResiliencePolicyBuilder
    .ForNode<CompositeTransformNode<RawOrder, EnrichedOrder, EnrichmentPipeline>, RawOrder>()
    .OnAny().Retry(maxRetries: 2)
    .Build();

builder.AddResiliencePolicy(compositeNode, parentPolicy);
builder.AddDeadLetterSink(new BoundedInMemoryDeadLetterSink());
```

**Hybrid** - handle expected errors in sub-pipeline, let critical ones propagate.

### Cancellation

Cancellation tokens propagate from parent to child. When the parent is cancelled, sub-pipelines are cancelled too. Always check the cancellation token in long-running sub-pipeline nodes.

## Nested Composition

Composite nodes can contain other composite nodes, creating multi-level hierarchies:

```csharp
// Level 1: Main pipeline
public class MainPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddSource(...);
        var process = builder.AddComposite<Raw, Processed, ProcessingPipeline>("process");
        var sink = builder.AddSink(...);
        builder.Connect(source, process);
        builder.Connect(process, sink);
    }
}

// Level 2: Processing pipeline (itself contains a composite)
public class ProcessingPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var input = builder.AddCompositeInput<Raw>();
        var validate = builder.AddComposite<Raw, Validated, ValidationPipeline>("validate");
        var transform = builder.AddTransform<TransformNode, Validated, Processed>();
        var output = builder.AddCompositeOutput<Processed>();
        builder.Connect(input, validate);
        builder.Connect(validate, transform);
        builder.Connect(transform, output);
    }
}
```

### Nesting Guidelines

| Depth | Recommendation |
|-------|----------------|
| 1 level | Common, recommended |
| 2 levels | Good for layered architectures |
| 3+ levels | Consider flattening |

Every level adds the cost of a complete sub-pipeline run for each item. See [Performance](#performance).

Context inheritance is configurable at each level - inner levels don't automatically inherit from outer levels.

## Performance

### Mark Sub-Pipelines as Cacheable

A composite node runs its sub-pipeline once for every item. By default, each of those runs calls `Define`, then builds and validates the graph again. If `Define` ignores the `PipelineContext` that it's given, add the `[CacheableGraph]` attribute, so that the graph is built once:

```csharp
using NPipeline.Attributes;

[CacheableGraph]
public class EnrichmentPipeline : IPipelineDefinition
{
    // ...
}
```

This is the most effective optimization for a composite node. The following table shows the cost of one level for each item, measured with a sub-pipeline of an input, one transform, and an output (.NET 10, Apple silicon):

| Sub-pipeline | Time per item | Allocated per item |
|--------------|---------------|--------------------|
| Without `[CacheableGraph]` | 15 μs | 30 KB |
| With `[CacheableGraph]` | 7 μs | 16 KB |

You can mark the parent pipeline too. For a parent that processes one item per run, marking both pipelines reduces a run from 45 μs to 15 μs. Two things differ when the parent is marked:

- The composite node keeps one runner for all runs of the parent, so a circuit breaker in the sub-pipeline keeps its state from one run of the parent to the next, as the parent's own breakers do.
- If you pass a `serviceProvider` to `AddComposite`, the parent's graph is rebuilt on every run, because the provider can be a scope that ends with the run. Marking the sub-pipeline still works.

For the rules that a marked definition must follow, see [Graph Caching](../performance/graph-caching.md#the-contract).

### When to Use Composition

| Scenario | Recommendation |
|----------|----------------|
| Complex business logic needing modularity | ✅ Use composition |
| Low-throughput pipelines (< 1,000 items/sec) | ✅ Composition overhead negligible |
| Reusable sub-pipelines across multiple parents | ✅ Good fit |
| Ultra-high throughput (millions/sec) | ❌ Use flat pipeline |
| Simple linear processing | ❌ Unnecessary overhead |
| Deep nesting (5+ levels) | ❌ Consider flattening |

### Optimization Tips

1. **Mark sub-pipelines with `[CacheableGraph]`** - see [Mark sub-pipelines as cacheable](#mark-sub-pipelines-as-cacheable)
2. **Minimize context inheritance** - `Default` (no data inheritance) is fastest
3. **Limit nesting depth** to 2–3 levels
4. **Use async operations** - non-blocking I/O in sub-pipelines

## Testing

### Test Sub-Pipelines Independently

```csharp
[Fact]
public async Task EnrichmentPipeline_EnrichesCorrectly()
{
    var result = await new PipelineTestHarness<EnrichmentPipeline>()
        .WithParameter(CompositeContextKeys.InputItem, new RawOrder { Id = 1 })
        .RunAsync();

    result.ShouldBeSuccessful();
}
```

### Test Parent with Mock Sub-Pipelines

Replace the composite node with a mock to test parent pipeline structure without running sub-pipelines.

### Test Context Inheritance

```csharp
[Fact]
public async Task SubPipeline_InheritsParameters_WhenConfigured()
{
    var result = await new PipelineTestHarness<ParentPipeline>()
        .WithParameter("connectionString", "Server=test;...")
        .RunAsync();

    // Verify sub-pipeline received the parameter
    result.ShouldBeSuccessful();
}
```

## Parent-Child Correlation

The composition extension links each child run to its parent through `context.RunIdentity`:

| Property | Description |
|-----|-------------|
| `ParentNodeId` | ID of the composite node in the parent pipeline |
| `ParentPipelineId` | GUID of the parent pipeline execution |
| `ParentPipelineName` | Name of the parent pipeline |
| `IsNested` | `true` for a child run, `false` for a top-level run |

Child graphs are accessible via `PipelineGraph.ChildGraphs` for inspection and tooling.

## Node ID Namespacing

Node IDs in sub-pipelines are automatically namespaced to avoid collisions. Use `CompositeNaming` helpers to work with namespaced IDs.

## Dependency Injection

```csharp
services.AddComposition();
```

When using DI, sub-pipeline definitions are resolved from the container. Set `fallbackToParameterlessWhenServiceMissing = true` to fall back to parameterless construction.

## Troubleshooting

| Problem | Cause | Fix |
|---------|-------|-----|
| Sub-pipeline missing parameters | Context inheritance disabled | Enable `InheritParentParameters` |
| Parent context modified by child | Bug - should not happen | File an issue |
| High overhead per item | Sub-pipeline graph rebuilt for every item, deep nesting, or heavy inheritance | Add `[CacheableGraph]` to the sub-pipeline, reduce nesting, use `Default` config |
| Sub-pipeline errors not handled | No resilience policy | Add policy on composite node or inside sub-pipeline |

## See Also

- [Pipeline Composition Guide](../guides/pipeline-composition.md) - step-by-step walkthrough
- [Extensions Overview](index.md)
