---
title: "Architecture Overview"
description: "High-level system design and component relationships in NPipeline."
order: 2
---

# Architecture Overview

This page is a map of NPipeline's internals. Use it to orient yourself before diving into specific subsystems.

## Component Diagram

```mermaid
flowchart TB
    subgraph User Code
        PD[IPipelineDefinition]
    end

    subgraph Pipeline Construction
        PB[PipelineBuilder]
        PG[PipelineGraph]
        ND[NodeDefinition]
    end

    subgraph Execution
        PR[PipelineRunner]
        PEO[PipelineExecutionOrchestrator]
        NF[INodeFactory]
        NE[INodeExecutor]
        TS[ITopologyService]
        ES[IExecutionStrategy]
    end

    subgraph Data Flow
        DS[IDataStream&lt;T&gt;]
        SN[ISourceNode&lt;T&gt;]
        TN[ITransformNode&lt;TIn,TOut&gt;]
        SK[ISinkNode&lt;T&gt;]
    end

    subgraph Cross-Cutting
        PC[PipelineContext]
        RP[IResiliencePolicy]
        OB[IObservabilitySurface]
        LN[ILineage]
    end

    PD -->|Define| PB
    PB -->|Build| PG
    PG -->|contains| ND
    PR -->|orchestrates| PEO
    PEO -->|uses| NF
    PEO -->|uses| NE
    PEO -->|uses| TS
    NE -->|delegates to| ES
    ES -->|processes| DS
    SN -->|produces| DS
    TN -->|transforms| DS
    SK -->|consumes| DS
    PC -.->|flows through| SN
    PC -.->|flows through| TN
    PC -.->|flows through| SK
    RP -.->|consulted by| ES
    OB -.->|observes| PEO
    LN -.->|records| PEO
```

## Major Subsystems

### Pipeline Construction (`NPipeline.Pipeline`, `NPipeline.Graph`)

Users define pipelines by implementing `IPipelineDefinition.Define(PipelineBuilder, PipelineContext)`. The builder collects node registrations and connections, then `Build()` produces a `PipelineGraph` - an immutable directed acyclic graph of `NodeDefinition` records connected by typed `Edge` objects.

Key types:

- `PipelineBuilder` - fluent API (split across partial classes: `.Build.cs`, `.Configuration.cs`, etc.)
- `PipelineGraph` / `PipelineGraphBuilder` - immutable graph with validation
- `NodeDefinition` - record holding node metadata (ID, type, kind, input/output types, execution strategy, merge strategy, lineage adapters)
- `NodeKind` - enum: Source, Transform, StreamTransform, Tap, Branch, Lookup, Batch, Sink, Join, Aggregate, Composite, CompositeInput, CompositeOutput

### Execution (`NPipeline.Execution`)

`PipelineRunner` is the main entry point. It delegates to `PipelineExecutionOrchestrator`, which coordinates the full execution lifecycle:

1. **Binding** - `IRuntimePipelineBinder` normalizes the graph before execution: applies option overrides and writes a `RuntimeNodeStreamContract` for every node into `ExecutionOptions.StreamContracts`
2. **Setup** - instantiate nodes via `INodeFactory`, resolve execution plans
3. **Topology** - `ITopologyService` computes topological order from the graph
4. **Node execution** - `INodeExecutor` executes each node in order, using `IExecutionStrategy` for transforms; before passing input streams to a non-join node, it validates stream item types against the node's `RuntimeNodeStreamContract`
5. **Lineage** - `ILineage` records data provenance if enabled
6. **Cleanup** - dispose nodes, streams, and context resources

Key types:

- `PipelineRunner` / `PipelineRunnerBuilder` - public entry points
- `PipelineExecutionOrchestrator` - internal orchestration
- `IRuntimePipelineBinder` / `RuntimePipelineBinder` - bind-time graph normalization and stream contracts
- `RuntimeNodeStreamContract` - per-node record of effective input/output item types and lineage state
- `INodeOptions` / `NodeOptionsCollection` - options set for a node or for the whole pipeline, looked up by type
- `IExecutionStrategy` - controls how a transform processes its input stream
- `NodeExecutionPlan` - pre-built execution plan for optimized dispatch

### Data Flow (`NPipeline.DataFlow`)

Data flows between nodes as `IDataStream<T>`, which extends `IAsyncEnumerable<T>`. Streams are lazy by default - items are pulled on demand.

Key types:

- `IDataStream<T>` - typed async stream
- `IForwardOnlyDataStream` - marker for streams that cannot be replayed
- `InMemoryDataStream<T>` - buffered collection
- `DataStream<T>` - wraps `IAsyncEnumerable<T>`

### Nodes (`NPipeline.Nodes`)

All nodes implement `INode` (marker interface extending `IAsyncDisposable`). The three primary interfaces:

- `ISourceNode<TOut>` - `OpenStream(context, ct)` → `IDataStream<TOut>`
- `ITransformNode<TIn, TOut>` - `TransformAsync(item, context, ct)` → `Task<TOut>`
- `ISinkNode<TIn>` - `ConsumeAsync(input, context, ct)` → `Task`

Additional interfaces: `IStreamTransformNode<TIn, TOut>`, `IAggregateNode<TIn, TResult>`, `IJoinNode<TIn1, TIn2, TOut>`, `IBranchNode`, `ILookupNode`, `IBatchNode`, `ICompositeNode`.

### Resilience (`NPipeline.Reliability`, `NPipeline.ErrorHandling`)

`PipelineResilienceOptions` describes three layers that can repeat work, plus what happens to an item that isn't retried:

- **Item retry (L1):** The per-item executor retries one item's transform in a transform node, waiting on the node's `ItemRetry.Backoff`. An optional circuit breaker guards each attempt.
- **Node restart (L2):** When a transform's `NodeRestart.MaxRestarts` is above zero, `Build()` wraps its strategy in the internal node restart strategy. A failed stream resumes from its checkpoint, the first input item whose outcome wasn't delivered. The wrapped strategy must implement `IResumableExecutionStrategy`.
- **Node retry (L3):** The error handling service executes a failed node again, but only before the node reads any input.

`IResiliencePolicy` makes every decision in all three layers. The options are advice that the policy receives with each failure. When you don't register a policy, `DefaultResiliencePolicy` follows the options exactly. `ResiliencePolicyBuilder` provides the fluent API. Every retry delay waits on `PipelineResilienceOptions.Time`, and the pipeline's cancellation token cancels it at once. For more information, see [The three resilience layers](../error-handling/three-layers.md).

### Configuration (`NPipeline.Configuration`)

Immutable record types: `ErrorHandlingConfiguration`, `LineageOptions`, `AggregateNodeConfiguration<T>`. The resilience option records (`PipelineResilienceOptions`, `ItemRetryOptions`, `NodeRestartOptions`, `NodeRetryOptions`, and `CircuitBreakerOptions`) live in `NPipeline.Reliability`. All use `with` expressions for modification.

### Observability (`NPipeline.Observability`)

`IObservabilitySurface` receives lifecycle events (pipeline started/completed, node started/completed). Implementations push to logging, metrics, and tracing systems.

### Lineage (`NPipeline.Lineage`)

`ILineage` builds lineage adapters at construction time and records provenance events during execution. Configurable via `LineageOptions`.

## Dependency Direction

Dependencies flow inward. The core `NPipeline` package has no dependency on extension packages. Extensions depend on the core.

```
Extensions → Core ← Connectors
                ↑
          Storage Providers
```

The core is self-contained: pipeline construction, execution, data flow, resilience, and configuration. Extensions add DI, parallelism, composition, testing, observability, and lineage.

## Next Steps

- [Design Principles](design-principles.md) - why the architecture is shaped this way
- [Execution Model](execution-model.md) - deep dive into how the runner works
- [Data Flow Internals](data-flow-internals.md) - stream and pipe implementation details
