---
title: "Testing"
description: "Test harness, in-memory nodes, mock nodes, assertion libraries, and advanced testing patterns."
order: 9
---

# Testing

The `NPipeline.Extensions.Testing` package provides utilities for testing pipelines: a fluent test harness, in-memory source/sink nodes, mock nodes, and error capture. Two companion packages add assertion methods for [FluentAssertions](#fluentassertions) and [AwesomeAssertions](#awesomeassertions).

## Installation

```bash
dotnet add package NPipeline.Extensions.Testing

# Pick one assertion library:
dotnet add package NPipeline.Extensions.Testing.FluentAssertions
# or
dotnet add package NPipeline.Extensions.Testing.AwesomeAssertions
```

## Test Harness

`PipelineTestHarness<TPipeline>` is the primary entry point for testing:

```csharp
var result = await new PipelineTestHarness<OrderPipeline>()
    .WithParameter("date", DateTime.Today)
    .CaptureErrors()
    .RunAsync();

result.ShouldBeSuccessful();
result.ShouldHaveNoErrors();
```

### Configuration Methods

```csharp
harness.WithParameter("key", value);            // set context parameter
harness.WithParameters(dictionary);             // set multiple parameters
harness.WithContextItem("key", value);          // set context item
harness.WithExecutionObserver(observer);        // attach observer
harness.CaptureErrors(ResilienceDecision.Skip); // record item and node errors, and apply this decision to them
```

### PipelineExecutionResult

| Property | Type | Description |
|----------|------|-------------|
| `Success` | `bool` | Whether the pipeline completed without unhandled errors |
| `Duration` | `TimeSpan` | Total execution time |
| `Errors` | `IReadOnlyList<Exception>` | Captured exceptions |
| `Context` | `PipelineContext` | The pipeline context after execution |

## In-Memory Nodes

### InMemorySourceNode\<T>

Provides items from a collection as a source stream:

```csharp
var source = builder.AddInMemorySource("test-source", new[]
{
    new Order { Id = 1, Amount = 100 },
    new Order { Id = 2, Amount = 200 }
});
```

### InMemorySinkNode\<T>

Captures all items written to a sink for inspection. `Items` doesn't keep them in order:

```csharp
var sink = builder.AddInMemorySink<Order>("test-sink");

// After the pipeline runs:
var items = context.GetSink<InMemorySinkNode<Order>>().Items;
```

### MockNode\<TIn, TOut>

Injects custom transform logic for testing. Add the node by type, then register the instance to use for it:

```csharp
var mock = builder.AddTransform<MockNode<Order, EnrichedOrder>, Order, EnrichedOrder>("mock-enrich");

builder.AddPreconfiguredNodeInstance(mock.Id, new MockNode<Order, EnrichedOrder>(
    (order, ctx, ct) => Task.FromResult(new EnrichedOrder
    {
        Id = order.Id,
        Total = order.Amount * 1.1m
    })));
```

### PassThroughTransformNode\<TIn, TOut>

Passes each item through unchanged, or converts it if the types differ. Use it to test pipeline structure:

```csharp
var pass = builder.AddPassThroughTransform<Order, Order>("pass");
```

## Builder Extensions

```csharp
// Source that emits the given items
builder.AddInMemorySource<T>(items);
builder.AddInMemorySource<T>(name, items);

// Source that emits the items set with context.SetSourceData(...)
builder.AddInMemorySource<T>();
builder.AddInMemorySource<T>(name);

// Transform that passes items through
builder.AddPassThroughTransform<TIn, TOut>();
builder.AddPassThroughTransform<TIn, TOut>(name);

// Sink that collects items. Pass the context to make the sink available from it before the run.
builder.AddInMemorySink<T>();
builder.AddInMemorySink<T>(name);
builder.AddInMemorySink<T>(context);
builder.AddInMemorySink<T>(name, context);
```

## Context Extensions

```csharp
// Before the run: supply the items for a source that was added without any
context.SetSourceData(orders);

// After the run: retrieve the in-memory sink
var sink = context.GetSink<InMemorySinkNode<Order>>();
```

If the context has no matching sink, `GetSink` throws an `InvalidOperationException`. To read the sink from a harness
result, call `result.GetSink<InMemorySinkNode<Order>>()`.

### Replacing a node with a test double

To swap one node of an existing pipeline for a test double, supply it through the context under the node's id (the
sanitized, lower-case form of its name):

```csharp
var context = new PipelineContext();
context.NodeEnvironment.PreconfiguredNodeInstances["order-sink"] = new InMemorySinkNode<Order>();

var result = await new PipelineTestHarness<OrderPipeline>(context)
    .CaptureErrors()
    .RunAsync();
```

The run owns an instance supplied this way and disposes it when the run ends. Create a new instance with each context:
one used again in a later run is already disposed. An id that matches no node fails the build.

## Testing Nodes with DI Dependencies

To run a pipeline whose nodes take services from a container, register a mock in place of the real service. Then give the
harness a runner and a context from that container. This example uses [Moq](https://github.com/devlooped/moq) and the
[dependency injection extension](dependency-injection.md):

```csharp
[Fact]
public async Task NotificationPipeline_SendsEmail()
{
    var emailService = new Mock<IEmailService>();
    emailService
        .Setup(s => s.SendAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()))
        .ReturnsAsync(true);

    var services = new ServiceCollection();
    services.AddLogging();
    services.AddNPipeline(typeof(NotificationPipeline).Assembly);
    services.AddSingleton(emailService.Object);

    await using var provider = services.BuildServiceProvider();
    await using var scope = provider.CreateAsyncScope();
    var runner = scope.ServiceProvider.GetRequiredService<IPipelineRunner>();
    await using var context = scope.ServiceProvider.CreatePipelineContext();

    var result = await new PipelineTestHarness<NotificationPipeline>(context, runner)
        .RunAsync();

    result.ShouldBeSuccessful();
    emailService.Verify(
        s => s.SendAsync(It.IsAny<string>(), It.IsAny<string>(), It.IsAny<CancellationToken>()),
        Times.AtLeastOnce);
}
```

If the test also calls your app's own registration code, register the mock after it, because the container uses the last
registration of a service.

Without a container, pass the mock to the node's constructor. You can then
[call the node directly](../testing/testing-pipelines.md#unit-testing-a-node), or
[use it in place of the pipeline's own node](#replacing-a-node-with-a-test-double).

## Testing Error Handling

Use `CaptureErrors()` to test resilience and error paths. It wraps whichever policy the run resolves, including one
the pipeline registers itself with `builder.AddResiliencePolicy(...)`: that policy still runs first, then the error is
captured and the harness's decision (`Skip` by default) applies.

```csharp
[Fact]
public async Task Pipeline_CapturesFormatErrors()
{
    var result = await new PipelineTestHarness<OrderPipeline>()
        .WithParameter("source", new[]
        {
            new RawOrder { Id = "abc" },  // invalid ID
            new RawOrder { Id = "123" }   // valid
        })
        .CaptureErrors()
        .RunAsync();

    result.ShouldHaveErrorCount(1);
    result.Errors[0].Should().BeOfType<FormatException>();
}

[Fact]
public async Task Pipeline_HandlesEmptySource()
{
    var result = await new PipelineTestHarness<OrderPipeline>()
        .WithParameter("source", Array.Empty<RawOrder>())
        .RunAsync();

    result.ShouldBeSuccessful();
    result.ShouldHaveNoErrors();
}
```

## Parameterized Tests

Use `[Theory]` and `[InlineData]` for data-driven testing:

```csharp
[Theory]
[InlineData(100, true)]
[InlineData(0, false)]
[InlineData(-1, false)]
public async Task OrderValidation_ChecksAmount(decimal amount, bool shouldPass)
{
    var result = await new PipelineTestHarness<ValidationPipeline>()
        .WithParameter("source", new[] { new Order { Amount = amount } })
        .CaptureErrors()
        .RunAsync();

    if (shouldPass)
        result.ShouldBeSuccessful();
    else
        result.ShouldHaveErrorCount(1);
}
```

## FluentAssertions

`NPipeline.Extensions.Testing.FluentAssertions` adds assertion methods using [FluentAssertions](https://fluentassertions.com/):

### Sink Assertions

```csharp
sink.ShouldHaveReceived(5);
sink.ShouldContain(o => o.Id == 1);
sink.ShouldContain(expectedOrder);
sink.ShouldNotContain(unexpectedOrder);
sink.ShouldOnlyContain(o => o.Amount > 0);
```

### Result Assertions

```csharp
result.ShouldBeSuccessful();
result.ShouldFail();
result.ShouldHaveNoErrors();
result.ShouldHaveErrorCount(3);
result.ShouldHaveErrorOfType<FormatException>();
result.ShouldCompleteWithin(TimeSpan.FromSeconds(5));
```

All result assertions return `PipelineExecutionResult` for fluent chaining:

```csharp
result.ShouldBeSuccessful()
      .ShouldHaveNoErrors()
      .ShouldCompleteWithin(TimeSpan.FromSeconds(10));
```

## AwesomeAssertions

`NPipeline.Extensions.Testing.AwesomeAssertions` provides the same assertion methods using [AwesomeAssertions](https://github.com/AwesomeAssertions/AwesomeAssertions). The API is identical to the FluentAssertions version.

## Best Practices

| Practice | Rationale |
|----------|-----------|
| **One behavior per test** | Isolate failures - test one node or one path per `[Fact]` |
| **Test success and failure paths** | Always test the error path, not just the happy path |
| **Use `[Theory]` for variants** | Data-driven tests are more maintainable than duplicated `[Fact]`s |
| **Mock external services** | Use Moq/NSubstitute for I/O dependencies (HTTP, DB, email) |
| **Keep tests fast** | Avoid real I/O - use `InMemorySourceNode` and `InMemorySinkNode` |
| **Test pipeline structure** | Use `PassThroughTransformNode` to verify wiring without logic |
| **Capture errors explicitly** | Always call `.CaptureErrors()` when testing error paths |
| **Assert on sink contents** | Use `ShouldContain` / `ShouldHaveReceived` for output verification |

## See Also

- [Testing Pipelines Guide](../testing/testing-pipelines.md) - step-by-step walkthrough
- [Test Utilities Guide](../testing/test-utilities.md) - advanced testing patterns
- [Extensions Overview](index.md)
