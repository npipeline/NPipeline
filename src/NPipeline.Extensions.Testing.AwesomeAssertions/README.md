# NPipeline.Extensions.Testing.AwesomeAssertions

NPipeline.Extensions.Testing.AwesomeAssertions provides AwesomeAssertions extensions for testing NPipeline pipelines. This package adds assertion methods
specifically designed for pipeline execution results and in-memory sink nodes, making it easier to write expressive and readable tests for your data processing
pipelines using the AwesomeAssertions library.

## About NPipeline

NPipeline is a high-performance, extensible data processing framework for .NET that enables developers to build scalable and efficient pipeline-based
applications. It provides a rich set of components for data transformation, aggregation, branching, and parallel processing, with built-in support for
resilience patterns and error handling.

## Installation

```bash
dotnet add package NPipeline.Extensions.Testing.AwesomeAssertions
```

## Requirements

- **.NET 8.0**, **9.0**, or **10.0**
- **AwesomeAssertions** (automatically included as a dependency)
- **NPipeline.Extensions.Testing** (automatically included as a dependency)

## Features

- **Pipeline Execution Assertions**: Assert on pipeline success, failure, errors, and execution time
- **AwesomeAssertions Integration**: Seamlessly integrates with the AwesomeAssertions library
- **In-Memory Sink Assertions**: Validate data captured by in-memory sink nodes
- **Test Result Validation**: Comprehensive validation of pipeline execution results
- **Chainable Assertions**: Assertions on a pipeline result return the result, so you can chain them

## Usage

### Basic Pipeline Execution Assertions

Run a pipeline with `PipelineTestHarness<TPipeline>`, and then assert on the result:

```csharp
using NPipeline.Extensions.Testing;
using NPipeline.Extensions.Testing.AwesomeAssertions;

var result = await new PipelineTestHarness<MyPipeline>().RunAsync();

result.ShouldBeSuccessful()
    .ShouldHaveNoErrors()
    .ShouldCompleteWithin(TimeSpan.FromSeconds(5));
```

`RunAsync` doesn't throw when the pipeline fails. The result contains the error instead:

```csharp
var result = await new PipelineTestHarness<FailingPipeline>().RunAsync();

result.ShouldFail()
    .ShouldHaveErrorCount(1);
```

To assert on the exception that a node threw, call `CaptureErrors`. It records each error and, by default, skips the item that caused it, so the run still
succeeds:

```csharp
var result = await new PipelineTestHarness<FailingPipeline>()
    .CaptureErrors()
    .RunAsync();

result.ShouldBeSuccessful()
    .ShouldHaveErrorCount(1)
    .ShouldHaveErrorOfType<InvalidOperationException>();
```

### In-Memory Sink Assertions

Get the in-memory sink from the result, and then assert on the items that it received. These methods don't return a value, so call each one separately:

```csharp
var sink = result.GetSink<InMemorySinkNode<int>>();

// Assert on received items
sink.ShouldHaveReceived(5);
sink.ShouldContain(42);
sink.ShouldNotContain(99);

// Assert with predicates
sink.ShouldContain(x => x > 10);
sink.ShouldOnlyContain(x => x >= 0);
```

### Complete Test Example

This example defines a pipeline and tests it with [xUnit](https://xunit.net/):

```csharp
using NPipeline.Extensions.Testing;
using NPipeline.Extensions.Testing.AwesomeAssertions;
using NPipeline.Pipeline;
using Xunit;

public class DoublingPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddInMemorySource("numbers", new[] { 1, 2, 3, 4, 5 });
        var transform = builder.AddTransform<int, int>(x => x * 2, "double");
        var sink = builder.AddInMemorySink<int>("results");

        builder.Connect(source, transform);
        builder.Connect(transform, sink);
    }
}

public class DoublingPipelineTests
{
    [Fact]
    public async Task Pipeline_Should_Process_Data_Correctly()
    {
        var result = await new PipelineTestHarness<DoublingPipeline>().RunAsync();

        result.ShouldBeSuccessful()
            .ShouldHaveNoErrors()
            .ShouldCompleteWithin(TimeSpan.FromSeconds(5));

        var sink = result.GetSink<InMemorySinkNode<int>>();
        sink.ShouldHaveReceived(5);
        sink.ShouldContain(2);
        sink.ShouldContain(10);
        sink.ShouldOnlyContain(x => x > 0);
    }
}
```

## Related Packages

- **[NPipeline](https://www.nuget.org/packages/NPipeline)** - Core pipeline framework
- **[NPipeline.Extensions.Testing](https://www.nuget.org/packages/NPipeline.Extensions.Testing)** - Core testing utilities for NPipeline

## License

This package is licensed under the [Business Source License 1.1](LICENSE.txt).

**Free for non-production use.** Production use is free for organizations with 4 or fewer developers and annual revenue of $5M AUD or less. Larger organizations require a [commercial license](https://npipeline.com). This license automatically converts to MIT two years after each release.
