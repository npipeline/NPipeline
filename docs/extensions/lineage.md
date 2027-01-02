---
title: "Lineage"
description: "Track data provenance with item-level correlation, sampling, redaction, overflow policies, and terminal outcomes."
order: 5
---

# Lineage

The `NPipeline.Extensions.Lineage` package provides data lineage tracking - recording the path each item takes through a pipeline, including transformations, filtering, dead-lettering, and errors. This is critical for compliance (GDPR, HIPAA), debugging, and data quality auditing.

## Installation

```bash
dotnet add package NPipeline.Extensions.Lineage
```

## Quick Start

```csharp
services.AddNPipeline(builder => { ... });
services.AddNPipelineLineage<LoggingPipelineLineageSink>();
```

Items flowing through the pipeline are automatically wrapped in `LineagePacket<T>` with a correlation ID. At each node, the lineage system records the traversal.

## Architecture

```
Source → wraps items in LineagePacket<T> (assigns CorrelationId)
       → each node appends LineageRecord events
       → terminal event per sampled correlation
       → ILineageCollector (thread-safe ConcurrentDictionary)
       → ILineageSink / IPipelineLineageSink (export)
```

### Core Contracts

| Type | Role |
|------|------|
| `ILineage` | Build-time adapter creation, stream wrapping/unwrapping, pipeline report recording |
| `LineageRecord` | Single traversal event (node ID, outcome, correlation ID, optional snapshots) |
| `ILineageCollector` | Thread-safe storage with per-correlation event tracking |
| `ILineageSink` | Item-level export (called per record) |
| `IPipelineLineageSink` | Pipeline-level export (called once at end of run) |
| `LineagePacket<T>` | Wraps items with `Data`, `CorrelationId`, `TraversalPath`, `LineageRecords`, `Collect` |

> **Runtime stream contract:** When item-level lineage is enabled, streams throughout execution carry `LineagePacket<T>` items, not `T` items directly. The `RuntimePipelineBinder` normalizes execution options (such as route predicates) to operate on `LineagePacket<T>` before execution starts. Sinks receive an `IDataStream<LineagePacket<T>>` input; the lineage adapter unwraps each packet to expose the inner `T` to your `ISinkNode<T>.ConsumeAsync` implementation. This unwrapping is strictly typed - the input stream must be `IDataStream<LineagePacket<T>>` or the build fails.

### LineageRecord Fields

| Field | Description |
|-------|-------------|
| `CorrelationId` | Identifies the item for as long as it stays one item (see [Item identity](#item-identity)) |
| `NodeId` | Node that produced this record |
| `PipelineId` / `PipelineName` | Pipeline context |
| `OutcomeReason` | Terminal or intermediate outcome |
| `IsTerminal` | Whether the item ended here. An item has one final record for each branch it was sent down |
| `TraversalPath` | Ordered list of node IDs visited |
| `ContributorCorrelationIds` | IDs of the items this one was made from, at most `MaxContributorsPerRecord` of them |
| `InputContributorCount` | How many items this one was made from, listed or not |
| `OutputEmissionCount` | How many outputs the item has in this node, when that is known |
| `InputSnapshot` / `OutputSnapshot` | JSON snapshots (when hop snapshots enabled) |
| `Data` | Item payload (subject to redaction) |

### Item identity

A correlation ID stands for one item. The item keeps it through every node that emits at most one output for each input, such as transforms, filters, and routes.

Where one item becomes several, or several become one, the outputs are new items with their own IDs:

| Node | Output | Input |
|------|--------|-------|
| Split: `AddSelectMany`, `AddUnbatcher` | New ID. Names the input as its contributor | Ends with `Emitted` and the number of outputs, or `ConsumedWithoutEmission` if it had none |
| Join | New ID. Names the two items that matched, or the one that didn't | Ends with `Joined`, or with `ConsumedWithoutEmission` if it never matched |
| Aggregate | New ID. Names the items in the group | Ends with `Aggregated`, or with `ConsumedWithoutEmission` if it arrived after its windows had closed |
| Batch: `AddBatcher` | New ID. Names the items in the batch | Ends with `Aggregated` |

To trace an output back to its sources, follow `ContributorCorrelationIds` from item to item. An item that was split off another always names it. An item made from several names them when `IncludeContributorCorrelationIds` is `true`. Only contributors whose lineage is collected are named, up to `MaxContributorsPerRecord`. `InputContributorCount` is always the full number.

### Outcomes

An item has one final record, where `IsTerminal` is `true`, for each place it ended:

| `LineageOutcomeReason` | In a final record | In an intermediate record |
|----------------------|-------------|-------------|
| `Emitted` | The item was split into several | The node passed the item on, or split it off another |
| `ConsumedWithoutEmission` | The item reached a sink, or a node consumed it without using it in an output | - |
| `FilteredOut` | The item was filtered out or skipped | - |
| `DeadLettered` | The item was sent to a dead-letter sink | - |
| `DroppedByBackpressure` | A parallel queue policy dropped the item | - |
| `Joined` | The item is part of a join's output | A join made the item |
| `Aggregated` | The item is part of an aggregate's output or a batch | An aggregate or a batch made the item |
| `Error` | - | The item failed in the node |

### How outputs are matched to inputs

Built-in execution strategies, including the sequential, parallel, and node restart strategies, report which input produced each output. So do the built-in filter, split, batch, and unbatch nodes, and joins and aggregates that derive from `KeyedJoinNode`, `TimeWindowedJoinNode`, `AggregateNode`, or `AdvancedAggregateNode`. Lineage therefore stays correct when a node:

- Skips, dead-letters, or drops an item, and so emits fewer outputs than it reads.
- Emits several outputs for one input, or one output for several inputs.
- Emits outputs out of order, as an unordered parallel strategy does.

The node where an item ends writes the item's records to the lineage sink. Set `EmitBackpressureDropRecords = false` to leave out backpressure drops.

Nodes you write yourself don't report:

| Your node | Without an `ILineageMapper` | With an `ILineageMapper` |
|-----------|-----------|-----------|
| Stream transform, or a custom execution strategy | The nth output is paired with the nth input. If the node emits an output before it has read the input to pair it with, that output and every later one start lineage of their own | Each output is matched as the mapper says |
| Stream transform with a `[TransformCardinality]` other than one-to-one | Outputs are paired with inputs if there are as many of one as of the other. Otherwise every output starts lineage of its own | Each output is matched as the mapper says |
| Join or aggregate that implements the interface directly, or overrides `ExecuteJoinAsync` | Every output names every input as a contributor | Each output is matched as the mapper says |

However a node's outputs relate to its inputs, lineage never changes what the node delivers. If a one-to-one node reads and emits different numbers of items, every item is still delivered, and a warning is logged. Set `Strict = true` to fail the run instead.

## Configuration

### LineageOptions Presets

Two built-in presets cover most use cases:

| Preset | Sampling | Intermediate Records | Snapshots | Best For |
|--------|----------|---------------------|-----------|----------|
| `LineageOptions.FastLineage` | Low | Disabled | Disabled | High-volume production |
| `LineageOptions.CompleteLineage` | 100% | Enabled | Enabled | Debugging, compliance |

Customize a preset with a record `with` expression:

```csharp
var options = LineageOptions.FastLineage with { SampleEvery = 100, RedactData = true };
```

Because `LineageOptions` is a record, `with` sets exactly the properties you name and copies the rest — including
setting a nullable back to `null`:

```csharp
var unbounded = LineageOptions.CompleteLineage with { MaterializationCap = null, OnMismatch = null };
```

### Sampling

**Deterministic sampling** - hash-based, consistent across runs. Items with `hash(correlationId) % SampleEvery == 0` are tracked.

**Random sampling** - probabilistic, different items tracked each run. Probability is `1/SampleEvery`.

Sampling is decided where an item enters the pipeline. An item split off another is tracked if that one is. An item made from several is tracked if any of them is.

**First items** - set `SampleFirst` to track that many of the first items of each source as well, whatever `SampleEvery` selects. Short runs then always have complete items to look at:

```csharp
builder.EnableItemLevelLineage(options => options with { SampleFirst = 100, SampleEvery = 1_000 });
```

| Scenario | Rate | `SampleEvery` |
|----------|------|---------------|
| Compliance / audit trails | 100% | 1 |
| Production monitoring | 1–10% | 10–100 |
| Development / debugging | 10–50% | 2–10 |
| High-volume analytics | 0.1–1% | 100–1000 |

### Data Redaction

When `redactData: true`, the `LineageRecord.Data` field is set to `null`. Traversal context, outcomes, and correlation metadata are preserved. Use for pipelines handling PII or sensitive data.

### Hop Snapshots

When `captureHopSnapshots: true`, each node records JSON snapshots of the item before and after transformation. Handle circular references silently. **Performance impact is high** - enable at conservative sampling rates (≥ 100).

### Overflow Policies

A node that declares a non-one-to-one cardinality or an `ILineageMapper`, and doesn't report where its outputs came from, holds its inputs and outputs in memory to match them. `MaterializationCap` limits how many. The overflow policy controls what happens beyond that. Except with `Strict`, every item is still delivered:

| Policy | Behavior | Use Case |
|--------|----------|----------|
| `Degrade` (default) | Pairs the nth output with the nth input, as they arrive | Production - memory-safe |
| `Strict` | Throws immediately | Development - fail-fast |
| `WarnContinue` | Logs a warning and keeps every item in memory | Testing - exact matching whatever the size |

```csharp
var options = new LineageOptions(
    sampleEvery: 100,
    deterministicSampling: true,
    redactData: true,
    materializationCap: 10_000,
    overflowPolicy: LineageOverflowPolicy.Degrade);
```

### Completeness Guarantees

| Option | Description |
|--------|-------------|
| `EnsurePerInputTerminalRecord` | Every sampled item gets a final record, also where it is split or becomes part of another |
| `EmitIntermediateNodeRecords` | Emit non-terminal records at each node |
| `EmitBackpressureDropRecords` | Emit terminal records for items dropped by queue policies |

## Querying Lineage

```csharp
// Get full history for a correlation
var history = collector.GetCorrelationHistory(correlationId);

// Get terminal outcome
var terminal = collector.GetTerminalReason(correlationId);

// Find unresolved correlations (items that entered but never got a terminal event)
var unresolved = collector.GetUnresolvedCorrelations();

// All records (for export)
var allRecords = collector.GetAllRecords();
```

## Pipeline Lineage Sinks

### Built-in

| Sink | Description |
|------|-------------|
| `LoggingPipelineLineageSink` | Logs the lineage report via `ILogger` |

### Custom

Implement `ILineageSink` (per-record) or `IPipelineLineageSink` (per-run):

```csharp
public class DatabaseLineageSink : IPipelineLineageSink
{
    public async Task RecordAsync(PipelineLineageReport report, CancellationToken ct)
    {
        // Persist report to database
    }
}
```

## Dependency Injection

```csharp
// With logging sink
services.AddNPipelineLineage<LoggingPipelineLineageSink>();

// With custom sink
services.AddNPipelineLineage<DatabaseLineageSink>();

// With factory
services.AddNPipelineLineage(sp =>
    new DatabaseLineageSink(sp.GetRequiredService<IDbConnection>()));

// With custom collector and sink
services.AddNPipelineLineage<CustomCollector, DatabaseLineageSink>();
```

### Registered Services

| Service | Implementation | Lifetime |
|---------|---------------|----------|
| `ILineage` | `LineageService` | Scoped |
| `ILineageCollector` | `LineageCollector` | Scoped |
| `IPipelineLineageSink` | User-specified | Scoped |
| `ILineageFactory` | `DiLineageFactory` | Scoped |
| `IPipelineLineageSinkProvider` | `DefaultPipelineLineageSinkProvider` | Scoped |

## Configuration Examples

**Production** - low overhead, privacy-safe:

```csharp
var options = new LineageOptions(
    sampleEvery: 100,
    deterministicSampling: true,
    redactData: true,
    materializationCap: 10_000,
    overflowPolicy: LineageOverflowPolicy.Degrade,
    emitBackpressureDropRecords: true);
```

**Development** - full visibility:

```csharp
var options = new LineageOptions(
    sampleEvery: 1,
    deterministicSampling: true,
    redactData: false,
    emitIntermediateNodeRecords: true,
    ensurePerInputTerminalRecord: true,
    captureHopSnapshots: true,
    overflowPolicy: LineageOverflowPolicy.WarnContinue);
```

## Performance

### Option Impact

| Option | Throughput Impact | Memory Impact |
|--------|-------------------|---------------|
| Lower `SampleEvery` | High | High |
| `RedactData = false` | Medium | High |
| `CaptureHopSnapshots = true` | High | High |
| `EmitIntermediateNodeRecords = true` | Medium | Medium |
| `IncludeContributorCorrelationIds = true` | Low–Medium | Medium |
| `EnsurePerInputTerminalRecord = true` | Low | Low |

### Best Practices

1. **Start with `FastLineage`** in production, customize with a `with` expression
2. **Use deterministic sampling** for debugging - same items tracked across runs
3. **Enable redaction** for PII/sensitive data
4. **Use `Degrade` overflow policy** in production - memory-safe
5. **Implement async sinks** - avoid blocking I/O in sink implementations
6. **Keep `EmitBackpressureDropRecords = true`** - queryable drop visibility

## Use Cases

| Use Case | Key Options |
|----------|-------------|
| **Compliance audit trails** | 100% sampling, deterministic, not redacted, ensure terminal records |
| **Correlation debugging** | Query `GetCorrelationHistory(id)` to trace item path |
| **Backpressure visibility** | `EmitBackpressureDropRecords = true` for drop dashboards |
| **Join/aggregate provenance** | `IncludeContributorCorrelationIds = true` |
| **Unresolved correlation monitoring** | `GetUnresolvedCorrelations()` for completeness gaps |
| **Privacy-conscious monitoring** | `RedactData = true`, 1–10% sampling |
| **Node health analysis** | Group records by node ID, count errors/dead-letters per node |

## See Also

- [Data Lineage Guide](../observability/data-lineage.md) - walkthrough with examples
- [Extensions Overview](index.md)
