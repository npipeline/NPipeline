---
title: "Observability"
description: "Pipeline and node metrics collection with pluggable sinks, custom collectors, and monitoring patterns."
order: 6
---

# Observability

The `NPipeline.Extensions.Observability` package provides pipeline and node-level metrics collection, execution observation, and pluggable sinks for monitoring. For distributed tracing, see the companion [OpenTelemetry](opentelemetry.md) package.

## Installation

```bash
dotnet add package NPipeline.Extensions.Observability
```

## Quick Start

```csharp
services.AddNPipeline(builder => { ... });
services.AddNPipelineObservability();
```

This enables automatic metrics collection for every pipeline run - node work timing, wait timing, throughput, retry counts, and pipeline lifecycle events.

Metrics are recorded when:

- **You register logging** (`services.AddLogging(...)` or a host). Without it, the built-in logging sinks log to a null
  logger.
- **The context is created via the container.** Use `serviceProvider.RunPipelineAsync<T>()`,
  `serviceProvider.CreatePipelineContext()` or `IObservablePipelineContextFactory`. A run with a `new PipelineContext()`
  records nothing and logs a warning. So does a runner from `PipelineRunner.Create()` when nodes use `WithObservability`.
- **You enable item counts per node.** Only nodes configured with `WithObservability` count items, unless you set
  `AutoObserveAllNodes`. Other nodes still report timing and outcome, with `ItemCountsRecorded = false`.

For nodes that return lazy streams, timing differentiates node setup completion from stream/dataflow completion. With per-node observability enabled via `WithObservability(...)`, node timing is finalized when stream consumption completes, not when the node first returns its output stream.

### Using the Observable Context Factory

```csharp
var contextFactory = serviceProvider.GetRequiredService<IObservablePipelineContextFactory>();
await using var context = contextFactory.Create();
// ExecutionObserver is already attached - metrics are collected automatically
```

## Node Metrics

`INodeMetrics` captures per-node execution data:

| Property | Type | Description |
|----------|------|-------------|
| `NodeId` | `string` | Node identifier |
| `PipelineId` | `Guid` | Pipeline run ID |
| `StartTime` / `EndTime` | `DateTimeOffset?` | Node timing window (for lazy stream nodes with `WithObservability`, end time is finalized at dataflow completion) |
| `DurationMs` | `double?` | Time the node spent on its own work, in milliseconds (primary duration metric) |
| `WorkDurationMs` | `double?` | Time the node spent on its own work, in milliseconds |
| `InputWaitDurationMs` | `double?` | Time the node waited for its input, in milliseconds |
| `OutputBlockDurationMs` | `double?` | Time the node waited for a downstream node to ask for more, in milliseconds |
| `WallDurationMs` | `double?` | Total elapsed node dataflow wall-clock duration in milliseconds |
| `Success` | `bool` | Whether execution succeeded |
| `ItemsProcessed` | `long` | Items consumed, each counted once even when a node restart reads it again |
| `ItemsReplayed` | `long` | Items a node restart read again after they had already been processed |
| `ItemsEmitted` | `long` | Items produced |
| `ItemCountsRecorded` | `bool` | Whether the node counted items. When false, counts are 0 because item counting is disabled |
| `Exception` | `Exception?` | Error, if any |
| `RetryCount` | `int` | Highest retry attempt number seen, at any retry layer |
| `RetryEvents` | `long` | Retries at every layer: item retry, node restart, and node retry |
| `RetriesExhausted` | `long` | Times a retry layer gave up on the node after retrying it |
| `CircuitBreakerTrips` | `long` | Times the node's circuit breaker opened |
| `PeakMemoryUsageMb` | `double?` | Memory delta (optional) |
| `ProcessorTimeMs` | `double?` | CPU time (optional) |
| `ThroughputItemsPerSec` | `double?` | Items/sec |
| `AverageItemProcessingMs` | `double?` | Average time per item |
| `ThreadId` | `int?` | Thread ID |

All counters use `Interlocked` operations for thread safety.

### Stream Timing Semantics

For lazy stream nodes, NPipeline emits two lifecycle moments:

1. **Execution completion** (`OnNodeCompleted`) - node setup/delegate returned.
2. **Dataflow completion** (`OnNodeDataflowCompleted`) - stream enumeration/scope disposal finished.

The built-in `MetricsCollectingExecutionObserver` uses dataflow completion plus timing buckets as the authoritative source when available. `DurationMs`/`WorkDurationMs` represent node-owned work, while `InputWaitDurationMs` and `WallDurationMs` preserve elapsed-time diagnostics. `ThroughputItemsPerSec` and `AverageItemProcessingMs` are derived from work duration.

Streams are lazy, so most nodes run only when a downstream node asks for the next item. Time spent in a downstream node counts as `OutputBlockDurationMs`, not as work, so a slow sink doesn't make the nodes above it look slow.

A node that runs in parallel reports its work as the time during which at least one worker had an item. Ten workers that each spend one second at the same time report one second of work. A parallel node doesn't report output block time, and reports input wait time only if you [turn it on](parallelism.md).

Timing breakdown values are captured as best-effort snapshots to avoid lock contention; under concurrent updates, small transient skew between buckets is possible.

If you implement a custom `IExecutionObserver`, handle `OnNodeDataflowCompleted(...)` when you need true stream runtime attribution.

### Resilience Events

The three retry layers report to the same observer, so one counter covers the whole pipeline:

- `OnRetry(NodeRetryEvent)` is raised before every retry. `Kind` says which layer retried: `RetryKind.ItemRetry`,
  `RetryKind.NodeRestart`, or `RetryKind.NodeRetry`.
- `OnRetryExhausted(RetryExhaustedEvent)` is raised when a layer gives up after at least one retry, just before the node
  fails with `RetryExhaustedException`. Failures that are never retried do not raise this event.
- `OnCircuitStateChanged(CircuitStateChangedEvent)` is raised on every breaker transition. The transition from `Open`
  to `HalfOpen` comes from a timer thread, not from the node's execution.

`OnRetryExhausted` and `OnCircuitStateChanged` are default interface methods, so existing observers compile unchanged.

## Pipeline Metrics

`IPipelineMetrics` captures pipeline-level data:

| Property | Type | Description |
|----------|------|-------------|
| `PipelineName` | `string` | Pipeline definition name |
| `RunId` | `Guid` | Unique execution identifier |
| `StartTime` / `EndTime` | `DateTimeOffset?` | Pipeline timestamps |
| `DurationMs` | `double?` | Total pipeline time |
| `Success` | `bool` | Overall success |
| `ItemsIn` | `long?` | Items emitted by source nodes; null when no source recorded item counts |
| `ItemsOut` | `long?` | Items processed by sink nodes; null when no sink recorded item counts |
| `TotalItemsProcessed` | `long` | Sum across all nodes (an item is counted once per node it passes through) |
| `NodeMetrics` | `IReadOnlyList<INodeMetrics>` | Per-node breakdown |
| `Exception` | `Exception?` | Error, if any |

Item counts are recorded only for nodes configured with `WithObservability`, so configure a pipeline's source and sink
nodes with it to get `ItemsIn` and `ItemsOut`, or set `AutoObserveAllNodes`. `INodeMetrics.Kind` reports each node's kind.

### Metrics Analysis

```csharp
// Find bottleneck nodes
var bottlenecks = pipelineMetrics.NodeMetrics
    .Where(m => m.DurationMs.HasValue)
    .OrderByDescending(m => m.DurationMs.Value)
    .Take(3);

// Find memory-intensive nodes
var memoryHeavy = pipelineMetrics.NodeMetrics
    .Where(m => m.PeakMemoryUsageMb.HasValue)
    .OrderByDescending(m => m.PeakMemoryUsageMb.Value)
    .Take(5);
```

## Configuration

### Options

```csharp
// Default (logging sinks, no memory metrics)
services.AddNPipelineObservability();

// Enable memory metrics (GC-based delta per node)
services.AddNPipelineObservability(ObservabilityExtensionOptions.WithMemoryMetrics);

// Count items at every node, not only those configured with WithObservability
services.AddNPipelineObservability(new ObservabilityExtensionOptions { AutoObserveAllNodes = true });
```

`ObservabilityExtensionOptions`:

| Property | Default | Description |
|----------|---------|-------------|
| `EnableMemoryMetrics` | `false` | Track per-node memory allocation delta |
| `AutoObserveAllNodes` | `false` | Observe nodes without `WithObservability` using `ObservabilityOptions.Default`. A node's specific options take precedence |

`AddNPipelineObservability` is safe to call more than once: the first call that passes options sets them, and a
surface or observer your app registered is never replaced. A call without options uses the defaults until a call with
options replaces them, so a library that registers observability before your app does can't hide your options. To adjust the options from a library or tool that runs on top of your
app's registration, use `ConfigureNPipelineObservability`. It works whether it runs before or after
`AddNPipelineObservability`:

```csharp
services.ConfigureNPipelineObservability(options => options with { EnableMemoryMetrics = true });
```

### Additional Execution Observers

Every `IExecutionObserver` registered in the container receives execution events, alongside the metrics observer.
Register your own with `AddScoped`, not `TryAddScoped`:

```csharp
services.AddScoped<IExecutionObserver, MyAuditObserver>();
```

An observer can't fail the run. If one throws, NPipeline logs the exception as a warning and continues.

### Registration Methods

**Default (logging sinks):**

```csharp
services.AddNPipelineObservability();
```

**Custom sinks:**

```csharp
services.AddNPipelineObservability<PrometheusMetricsSink, PrometheusPipelineMetricsSink>();
```

**Factory delegates:**

```csharp
services.AddNPipelineObservability(
    sp => new PrometheusMetricsSink(sp.GetRequiredService<IMeterProvider>()),
    sp => new PrometheusPipelineMetricsSink());
```

**Custom collector:**

```csharp
services.AddNPipelineObservability<CustomCollector, LoggingMetricsSink, LoggingPipelineMetricsSink>();
```

**Custom collector with factory:**

```csharp
services.AddNPipelineObservability<LoggingMetricsSink, LoggingPipelineMetricsSink>(
    collectorFactory: sp => new CustomObservabilityCollector());
```

### Service Lifetimes

| Service | Lifetime | Rationale |
|---------|----------|-----------|
| `IObservabilityCollector` | Scoped | One instance per pipeline run |
| `IMetricsSink` | Scoped | New instance per pipeline run |
| `IPipelineMetricsSink` | Scoped | New instance per pipeline run |
| `IObservabilityFactory` | Scoped | Resolves scoped collector instances |
| `IObservabilitySurface` | Scoped | Orchestrates pipeline/node lifecycle |

## Metrics Sinks

### Built-in

| Sink | Description |
|------|-------------|
| `LoggingMetricsSink` | Logs node metrics via `ILogger` |
| `LoggingPipelineMetricsSink` | Logs pipeline metrics via `ILogger` |

A metrics sink can't fail the run, because the sinks are created and called after the nodes finish. If the container can't
create a sink, or a sink throws, NPipeline logs the exception as an error and sends no more of that run's metrics.

### Custom Sink Example

```csharp
public sealed class ApplicationInsightsSink : IMetricsSink
{
    private readonly ITelemetryClient _client;

    public ApplicationInsightsSink(ITelemetryClient client) => _client = client;

    public Task RecordAsync(INodeMetrics metrics, CancellationToken ct)
    {
        _client.TrackEvent("NodeCompleted", new Dictionary<string, string>
        {
            ["NodeId"] = metrics.NodeId,
            ["Success"] = metrics.Success.ToString()
        }, new Dictionary<string, double>
        {
            ["DurationMs"] = metrics.DurationMs ?? 0,
            ["ItemsProcessed"] = metrics.ItemsProcessed,
            ["Throughput"] = metrics.ThroughputItemsPerSec ?? 0
        });
        return Task.CompletedTask;
    }
}
```

### Composite Sink (Multiple Destinations)

```csharp
public sealed class CompositeMetricsSink : IMetricsSink
{
    private readonly IEnumerable<IMetricsSink> _sinks;

    public CompositeMetricsSink(IEnumerable<IMetricsSink> sinks) => _sinks = sinks;

    public async Task RecordAsync(INodeMetrics metrics, CancellationToken ct)
    {
        await Task.WhenAll(_sinks.Select(s => s.RecordAsync(metrics, ct)));
    }
}
```

### Configuration-Based Sink Selection

```csharp
services.AddNPipelineObservability(
    metricsSinkFactory: sp =>
    {
        var config = sp.GetRequiredService<IConfiguration>();
        return config["Observability:SinkType"] switch
        {
            "AppInsights" => new ApplicationInsightsSink(...),
            "Prometheus" => new PrometheusSink(...),
            _ => new LoggingMetricsSink(...)
        };
    },
    pipelineMetricsSinkFactory: sp => new LoggingPipelineMetricsSink(...));
```

## Advanced Patterns

### Conditional Registration

```csharp
if (configuration.GetValue<bool>("Observability:Enabled", true))
    services.AddNPipelineObservability();
```

### Serilog Integration

```csharp
Log.Logger = new LoggerConfiguration()
    .WriteTo.Console()
    .WriteTo.File("logs/pipeline-.txt", rollingInterval: RollingInterval.Day)
    .CreateLogger();

services.AddLogging(b => b.AddSerilog());
services.AddNPipelineObservability();
```

### Log Enrichment

```csharp
public sealed class EnrichedLoggingSink : IMetricsSink
{
    private readonly ILogger _logger;

    public Task RecordAsync(INodeMetrics metrics, CancellationToken ct)
    {
        using (_logger.BeginScope(new Dictionary<string, object?>
        {
            ["NodeId"] = metrics.NodeId,
            ["Success"] = metrics.Success
        }))
        {
            _logger.LogInformation(
                "Node {NodeId}: {ItemsProcessed} items in {DurationMs}ms",
                metrics.NodeId, metrics.ItemsProcessed, metrics.DurationMs);
        }
        return Task.CompletedTask;
    }
}
```

## Best Practices

1. Use **scoped lifetimes** for collectors - one per pipeline run
2. **Handle cancellation** in async sinks
3. **Buffer writes** in custom sinks - avoid per-record I/O to external systems
4. **Batch persistence** for high-volume pipelines
5. **Use `EnableMemoryMetrics` sparingly** - GC-based measurement adds overhead

## See Also

- [OpenTelemetry](opentelemetry.md) - distributed tracing
- [Metrics & Monitoring Guide](../observability/metrics-and-monitoring.md) - step-by-step walkthrough
- [Extensions Overview](index.md)
