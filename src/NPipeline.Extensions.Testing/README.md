# NPipeline Extensions Testing

NPipeline Extensions Testing is a comprehensive testing utilities package designed to help developers test their NPipeline pipelines effectively. This package
provides in-memory test nodes, a test harness framework, assertion helpers, and pipeline testing utilities to simplify unit testing, integration testing, and
performance testing of data processing pipelines.

## About NPipeline

NPipeline is a high-performance, extensible data processing framework for .NET that enables developers to build scalable and efficient pipeline-based
applications. It provides a rich set of components for data transformation, aggregation, branching, and parallel processing, with built-in support for
resilience patterns and error handling.

## Installation

```bash
dotnet add package NPipeline.Extensions.Testing
```

## Requirements

- **.NET 8.0**, **9.0**, or **10.0**
- **NPipeline** core package
- **xUnit**, **NUnit**, or **MSTest** for test framework integration

## Key Features

- **In-Memory Test Nodes**: Source and sink nodes that operate entirely in memory for fast, isolated testing
- **Test Harness Framework**: Fluent API for setting up and executing pipeline tests with assertion capabilities
- **Assertion Helpers**: Utilities to verify pipeline behavior, output, and performance characteristics
- **Pipeline Testing Utilities**: Specialized classes for running pipelines in test scenarios and capturing results
- **Error Simulation**: Components to simulate errors and test error handling behavior
- **Performance Testing**: The duration of each run, with an assertion for a time limit

## Usage Examples

These examples use [xUnit](https://xunit.net/) and the assertion helpers in this package. To write assertions in the style of AwesomeAssertions or
FluentAssertions instead, add `NPipeline.Extensions.Testing.AwesomeAssertions` or `NPipeline.Extensions.Testing.FluentAssertions`.

The first example shows its `using` directives. Some of the later ones also need `NPipeline.Execution`, `NPipeline.Nodes`, or `NPipeline.Reliability`.

### Basic Pipeline Testing

`PipelineTestHarness<TPipeline>` runs a pipeline definition and returns a result that you can assert on:

```csharp
using NPipeline.Extensions.Testing;
using NPipeline.Pipeline;
using Xunit;

public class GreetingPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var names = (string[])context.Parameters["names"];

        var source = builder.AddInMemorySource("names", names);
        var greet = builder.AddTransform<string, string>(name => $"Hello, {name}", "greet");
        var sink = builder.AddInMemorySink<string>("greetings");

        builder.Connect(source, greet);
        builder.Connect(greet, sink);
    }
}

public class GreetingPipelineTests
{
    [Fact]
    public async Task GreetsEveryName()
    {
        var result = await new PipelineTestHarness<GreetingPipeline>()
            .WithParameter("names", new[] { "Ana", "Ben" })
            .RunAsync();

        result.AssertSuccess();

        // The sink doesn't keep items in order, so sort them before you compare.
        var sink = result.GetSink<InMemorySinkNode<string>>();
        Assert.Equal(new[] { "Hello, Ana", "Hello, Ben" }, sink.Items.Order());
    }
}
```

### In-Memory Node Usage

If you add an in-memory source without items, it reads them from the context. This lets each test supply its own data:

```csharp
public class LabelPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddInMemorySource<int>("numbers");
        var label = builder.AddTransform<int, string>(number => $"Processed: {number}", "label");
        var sink = builder.AddInMemorySink<string>("labels");

        builder.Connect(source, label);
        builder.Connect(label, sink);
    }
}
```

The in-memory nodes also work without the harness. This example runs the pipeline with a `PipelineRunner`:

```csharp
await using var context = new PipelineContext();
context.SetSourceData(new[] { 1, 2, 3, 4, 5 });

await PipelineRunner.Create().RunAsync<LabelPipeline>(context);

var sink = context.GetSink<InMemorySinkNode<string>>();
Assert.Equal(5, sink.Items.Count);
Assert.Contains("Processed: 3", sink.Items);
```

### Test Harness Setup

Configure the run with the harness's fluent methods. Create a new harness for each run:

```csharp
var result = await new PipelineTestHarness<OrderPipeline>()
    .WithParameter("batchSize", 100)
    .WithParameter("timeout", TimeSpan.FromSeconds(30))
    .WithContextItem("testMode", true)
    .WithExecutionObserver(observer)
    .CaptureErrors(ResilienceDecision.Skip)
    .RunAsync(cancellationToken);
```

`CaptureErrors` records each item and node error, and applies the decision that you pass to it. The default is `Skip`. The decision replaces the one from the
pipeline's own resilience policy.

### Assertion Examples

The assertion methods return the result, so you can chain them. In this example, `ParsePipeline` converts strings to numbers:

```csharp
var result = await new PipelineTestHarness<ParsePipeline>()
    .WithParameter("values", new[] { "1", "not a number", "3" })
    .CaptureErrors()
    .RunAsync();

// The invalid item is recorded and skipped, so the run still succeeds.
result.AssertSuccess()
    .AssertErrorCount(1)
    .AssertErrorOfType<FormatException>()
    .AssertCompletedWithin(TimeSpan.FromSeconds(5));
```

`RunAsync` doesn't throw when the pipeline fails. The result contains the error instead:

```csharp
var result = await new PipelineTestHarness<ParsePipeline>()
    .WithParameter("values", new[] { "not a number" })
    .RunAsync();

result.AssertFailure();
Assert.Single(result.Errors);
```

## Testing Patterns

### Unit Testing Nodes

To test a node on its own, call it directly:

```csharp
public class WordLengthNode : TransformNode<string, int>
{
    public override ValueTask<int> TransformAsync(string item, PipelineContext context, CancellationToken cancellationToken) =>
        ValueTask.FromResult(item.Length);
}

public class WordLengthNodeTests
{
    [Fact]
    public async Task ReturnsTheLengthOfTheWord()
    {
        var node = new WordLengthNode();

        var length = await node.TransformAsync("medium", new PipelineContext(), CancellationToken.None);

        Assert.Equal(6, length);
    }
}
```

### Integration Testing

To test a complete pipeline without its external systems, replace the nodes that use them. Supply each replacement through the context, under the ID of the node
that it replaces. A node's ID is the sanitized, lowercase form of its name:

```csharp
[Fact]
public async Task SavesEveryOrder()
{
    var database = new InMemorySinkNode<Order>();

    var context = new PipelineContext();
    var replacements = context.NodeEnvironment.PreconfiguredNodeInstances;
    replacements["orders"] = new InMemorySourceNode<Order>(new[] { new Order(1), new Order(2) });
    replacements["enrich"] = new MockNode<Order, Order>((order, _, _) => Task.FromResult(order with { Customer = "Test" }));
    replacements["database"] = database;

    var result = await new PipelineTestHarness<OrderPipeline>(context).RunAsync();

    result.AssertSuccess();
    Assert.Equal(2, database.Items.Count);
    Assert.All(database.Items, order => Assert.Equal("Test", order.Customer));
}
```

To test how the pipeline handles a failure, replace a node with an `ExceptionThrowingNode`:

```csharp
[Fact]
public async Task FailsWhenEnrichmentTimesOut()
{
    var context = new PipelineContext();
    var replacements = context.NodeEnvironment.PreconfiguredNodeInstances;
    replacements["orders"] = new InMemorySourceNode<Order>(new[] { new Order(1) });
    replacements["enrich"] = new ExceptionThrowingNode<Order>(new TimeoutException());
    replacements["database"] = new InMemorySinkNode<Order>();

    var result = await new PipelineTestHarness<OrderPipeline>(context).RunAsync();

    result.AssertFailure();
}
```

### Performance Testing

Each result includes the duration of the run. Test machines vary in speed, so set limits with plenty of room:

```csharp
[Fact]
public async Task HandlesALargeVolume()
{
    var names = Enumerable.Range(1, 10_000).Select(i => $"Name {i}").ToArray();

    var result = await new PipelineTestHarness<GreetingPipeline>()
        .WithParameter("names", names)
        .RunAsync();

    result.AssertSuccess()
        .AssertCompletedWithin(TimeSpan.FromSeconds(10));

    var itemsPerSecond = names.Length / result.Duration.TotalSeconds;
    Assert.True(itemsPerSecond > 1_000, $"Processed {itemsPerSecond:N0} items per second.");
}
```

## License

This package is licensed under the [MIT License](LICENSE.txt). You are free to use, modify, and distribute it in personal, open-source, and commercial projects without restriction.
