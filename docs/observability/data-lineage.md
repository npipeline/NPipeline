---
title: "Data Lineage"
description: "Track data provenance through pipelines with per-item correlation and pipeline-level reports."
order: 4
---

# Data Lineage

> **Prerequisites:** [Defining Pipelines](../guides/defining-pipelines.md), [Dependency Injection](../guides/dependency-injection.md)

The `NPipeline.Extensions.Lineage` package tracks how data flows through your pipeline - which node produced each [item](../reference/glossary.md#item), what transforms it passed through, and where it ended up.

## Installation

```bash
dotnet add package NPipeline.Extensions.Lineage
```

## Setup

Lineage has two independent levels. Turn on only what you need.

### Pipeline-level reports

A `PipelineLineageReport` describes the graph — nodes, edges and declared types — so it needs no per-item
tracking. Registering the extension is enough:

```csharp
services.AddNPipeline(Assembly.GetExecutingAssembly());
services.AddNPipelineLineage(); // logs lineage reports via ILogger
```

To send reports somewhere else, register your own sink. Either of these works on its own:

```csharp
// Through DI, for every pipeline in the application:
services.AddNPipelineLineage(sp => new MyPipelineLineageSink());

// Or per pipeline, in the definition:
builder.AddPipelineLineageSink<MyPipelineLineageSink>();
```

To enable lineage tracking without choosing a pipeline lineage sink, for example in a tool that reads lineage from
`ILineageCollector`, use `AddNPipelineLineageCore()`. It registers no default sink, so a run reports its pipeline
lineage only to a sink the pipeline or the app configures. It can be combined with `AddNPipelineLineage` in either
order.

### Item-level lineage

Per-item tracking wraps every item at every node, so it is opt-in per pipeline:

```csharp
public void Define(PipelineBuilder builder, PipelineContext context)
{
    builder.EnableItemLevelLineage();
    // ... add nodes and connections
}
```

An `ILineageSink` (item-level) is only invoked when item-level lineage is enabled. Configuring one without
calling `EnableItemLevelLineage()` logs a warning, because the sink would otherwise never fire.

### Sinks registered by type

When you add a sink to the builder by type, with `AddLineageSink<T>()` or `AddPipelineLineageSink<T>()`, the run creates
it. With dependency injection, constructor arguments come from the container. Without it, the type needs a public
constructor that takes only loggers and optional parameters. If the sink can't be created, the run fails before any node
starts, with an error that names the type and the cause.

### Without dependency injection

`AddNPipelineLineage()` gives the DI runner its lineage module. A runner built without DI needs one too, or it tracks
nothing. Build it with `UseLineage()`, and configure sinks in the pipeline definition:

```csharp
var runner = new PipelineRunnerBuilder().UseLineage().Build();

await using var context = new PipelineContext(PipelineContextConfiguration.WithLogging(loggerFactory));
await runner.RunAsync<MyPipelineDefinition>(context);
```

With a runner from `PipelineRunner.Create()`, item-level lineage fails the build, and a configured pipeline lineage
sink logs a warning instead of receiving a report.

## What Gets Tracked

### Pipeline-Level Lineage

After each run, a `PipelineLineageReport` is generated — no `EnableItemLevelLineage()` required — containing:

- Pipeline name, ID, and run ID
- All nodes with type information (`NodeLineageInfo`: ID, type name, input/output types)
- All edges between nodes (`EdgeLineageInfo`: source → target)
- The complete DAG structure

### Item-Level Lineage

When enabled with `EnableItemLevelLineage()`, each item gets a unique correlation ID:

- **Transform records** - each node the item passed through
- **Final record** - where the item ended, and why: a sink consumed it, it was filtered out or dead-lettered, or it became
  part of other items
- **Error records** - if the item failed processing

An item that is split, joined, aggregated, or batched ends there. The items made from it have IDs of their own, and list
the IDs they came from in `ContributorCorrelationIds`. For the rules, see
[Item identity](../extensions/lineage.md#item-identity).

A dead-lettered item's envelope has the same ID in `Attribution.CorrelationId`, so you can look up how the item got there.

## Configuration

`LineageOptions` controls all lineage behavior. Two presets are available:

```csharp
// Fast: throughput-oriented, reduced detail (default)
builder.EnableItemLevelLineage(LineageOptions.FastLineage);

// Complete: full detail for compliance and debugging
builder.EnableItemLevelLineage(LineageOptions.CompleteLineage);
```

Or customize individual settings:

```csharp
builder.EnableItemLevelLineage(options => options with
{
    SampleEvery = 100,
    DeterministicSampling = true,
    RedactData = true,
    CaptureHopSnapshots = false,
    OverflowPolicy = LineageOverflowPolicy.Degrade,
    MaterializationCap = 10000
});
```

### Sampling

| Setting | Default | Description |
|---------|---------|-------------|
| `SampleEvery` | `100` | Track lineage for every Nth item (1 = all items) |
| `SampleFirst` | `0` | Also track this many of the first items of each source |
| `DeterministicSampling` | `true` | Hash-based (reproducible) vs random (representative) |

**Sampling rate guidelines:**

| Scenario | Recommended Rate |
|----------|-----------------|
| Compliance / audit | `SampleEvery = 1` (100%) |
| Production monitoring | `SampleEvery = 10–100` (1–10%) |
| Development / debugging | `SampleEvery = 2–10` (10–50%) |
| High-volume analytics | `SampleEvery = 100–1000` (0.1–1%) |

### Data Capture Options

| Setting | Default | Description |
|---------|---------|-------------|
| `CaptureHopTimestamps` | `true` | Record timestamps at each node |
| `CaptureDecisions` | `true` | Record resilience decisions (skip, retry, dead-letter) |
| `CaptureObservedCardinality` | `true` | Record input/output counts per node |
| `CaptureAncestryMapping` | `false` | Track full ancestry chain |
| `CaptureHopSnapshots` | `false` | Serialize item before/after each node (expensive) |
| `MaxHopRecordsPerItem` | `256` | Maximum lineage records per correlation ID |
| `RedactData` | `true` | Set `lineageRecord.Data` to null (useful for PII) |

> ⚠️ **Warning:** `CaptureHopSnapshots` serializes items at every node hop. Use with `SampleEvery ≥ 100` to limit overhead.

### Overflow Policies

When the `MaterializationCap` is reached, the policy decides how the rest of the node's items are matched. Only `Strict`
stops the run; the others deliver every item:

| Policy | Behavior | Use When |
|--------|----------|----------|
| `Degrade` (default) | Pairs the nth output with the nth input, as they arrive | Production - graceful degradation |
| `Strict` | Throws immediately | Memory limits are critical |
| `WarnContinue` | Logs a warning and keeps every item in memory | Development / debugging |

### Backpressure

With item-level lineage on, each transform's lineage adapter reads its input ahead of the transform. For streaming
mappings it reads at most `AdapterBufferSize` items ahead (default 64), so a slow sink still slows the source. A
cap-aware mapping may read `MaterializationCap + AdapterBufferSize` ahead. A mapping that materializes the whole input
(no cap, or `WarnContinue`) holds the node's whole input by design.

### Emission Options

| Setting | Default | Description |
|---------|---------|-------------|
| `EnsurePerInputTerminalRecord` | `true` | Write a final record for every tracked item |
| `EmitBackpressureDropRecords` | `true` | Emit records when items are dropped by backpressure |
| `IncludeContributorCorrelationIds` | `true` | List contributor IDs on items made from several others |
| `MaxContributorsPerRecord` | `100` | Maximum contributor IDs on one record (0 = no limit). All contributors are still counted |
| `EmitIntermediateNodeRecords` | `true` | Emit records for intermediate (non-terminal) nodes |

## Custom Lineage Sinks

Replace the default logging sink:

```csharp
services.AddNPipelineLineage<DatabaseLineageSink>();
```

Implement `IPipelineLineageSink` to store lineage reports:

```csharp
public class DatabaseLineageSink : IPipelineLineageSink
{
    public Task WriteAsync(PipelineLineageReport report, CancellationToken ct)
    {
        // Store report in your lineage database
    }
}
```

## Querying Lineage

`context.Lineage.LineageCollector` is populated when item-level lineage is enabled and an `ILineageCollector` is
registered (`AddNPipelineLineage()` registers one). It receives the same records as any configured
`ILineageSink`, so you can query a run instead of streaming it:

```csharp
var collector = context.Lineage.LineageCollector; // null unless item-level lineage is enabled
var history = collector.GetCorrelationHistory(correlationId);
var unresolved = collector.GetUnresolvedCorrelations();
var allRecords = collector.GetAllRecords();
```

The collector holds every record for the lifetime of the run, so memory grows with the number of tracked
items. On high-volume pipelines, sample via `LineageOptions` or use a sink instead.

## Performance Tuning

Lineage adds per-item overhead proportional to the options enabled. To minimize impact:

1. Increase `SampleEvery` - every 100th item is usually sufficient for monitoring
2. Disable `CaptureHopSnapshots` - serialization is the most expensive operation
3. Set `RedactData = true` - avoids storing large payloads
4. Use `LineageOptions.FastLineage` as a starting point
5. Set a `MaterializationCap` to bound memory usage

## Next Steps

- [Lineage Extension Reference](../extensions/lineage.md) - collector, service, sampling, and sink details
- [Metrics and Monitoring](metrics-and-monitoring.md) - operational metrics
- [OpenTelemetry](opentelemetry.md) - distributed tracing
- [Pipeline Context](../guides/pipeline-context.md) - accessing lineage in nodes
