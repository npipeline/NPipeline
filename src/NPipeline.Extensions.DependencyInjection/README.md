# NPipeline Extensions for DependencyInjection

NPipeline.Extensions.DependencyInjection provides seamless integration between NPipeline and Microsoft.Extensions.DependencyInjection, enabling automatic node
discovery, service lifetime management, and dependency injection support for pipeline components.

## About NPipeline

NPipeline is a high-performance, extensible data processing framework for .NET that enables developers to build scalable and efficient pipeline-based
applications. It provides a rich set of components for data transformation, aggregation, branching, and parallel processing, with built-in support for
resilience patterns and error handling.

## Installation

```bash
dotnet add package NPipeline.Extensions.DependencyInjection
```

## Requirements

- **.NET 8.0, 9.0, or 10.0**
- **Microsoft.Extensions.DependencyInjection.Abstractions** 10.0.0 or later
- **NPipeline** core package

## Features

- **Automatic Node Discovery**: Scan assemblies and automatically register pipeline components
- **Service Lifetime Management**: Control the lifetime of nodes, policies, and sinks (Transient, Scoped, Singleton)
- **Dependency Injection Support**: Inject dependencies into nodes, resilience policies, and other components
- **Assembly Scanning**: Automatically discover and register pipeline components from specified assemblies
- **Fluent Configuration API**: Intuitive builder pattern for configuring NPipeline services
- **Pipeline Execution from Service Provider**: Execute pipelines directly from your DI container
- **Error Handling Registration**: Register resilience policies and dead letter sinks with DI support
- **Safe Type Loading**: Robust assembly scanning that handles reflection exceptions gracefully

## Usage

### Basic Registration

```csharp
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Extensions.DependencyInjection;

// Register NPipeline with basic configuration
var services = new ServiceCollection();

services.AddNPipeline(builder =>
{
    builder.AddNode<MyTransformNode>()
           .AddNode<MySourceNode>()
           .AddPipeline<MyDataProcessingPipeline>()
           .AddResiliencePolicy<MyResiliencePolicy>();
});

var serviceProvider = services.BuildServiceProvider();
```

### Assembly Scanning

```csharp
using System.Reflection;
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Extensions.DependencyInjection;

var services = new ServiceCollection();

// Scan the current assembly for pipeline components
services.AddNPipeline(Assembly.GetExecutingAssembly());

// Or scan multiple assemblies
services.AddNPipeline(
    Assembly.GetExecutingAssembly(),
    typeof(MyOtherNode).Assembly,
    typeof(ExternalPipeline).Assembly);

// Or use the builder with assembly scanning
services.AddNPipeline(builder =>
{
    builder.ScanAssemblies(
        Assembly.GetExecutingAssembly(),
        typeof(MyOtherNode).Assembly);
});
```

### Custom Service Lifetimes

```csharp
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Extensions.DependencyInjection;

var services = new ServiceCollection();

services.AddNPipeline(builder =>
{
    // Register nodes with specific lifetimes
    builder.AddNode<SingletonNode>(ServiceLifetime.Singleton)
           .AddNode<ScopedNode>(ServiceLifetime.Scoped)
           .AddNode<TransientNode>(ServiceLifetime.Transient);

    // Register pipelines with specific lifetimes
    builder.AddPipeline<MyPipeline>(ServiceLifetime.Scoped);

    // Register resilience policies and dead letter sinks with specific lifetimes
    builder.AddResiliencePolicy<MyResiliencePolicy>(ServiceLifetime.Singleton)
           .AddDeadLetterSink<MyDeadLetterSink>(ServiceLifetime.Scoped);
});
```

### Pipeline Execution from Service Provider

```csharp
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Extensions.DependencyInjection;

// Set up services
var services = new ServiceCollection();
services.AddNPipeline(builder =>
{
    builder.AddNode<MySourceNode>()
           .AddNode<MyTransformNode>()
           .AddNode<MySinkNode>()
           .AddPipeline<MyDataPipeline>();
});

var serviceProvider = services.BuildServiceProvider();

// Execute pipeline without parameters
await serviceProvider.RunPipelineAsync<MyDataPipeline>();

// Execute pipeline with parameters
var parameters = new Dictionary<string, object>
{
    ["BatchSize"] = 1000,
    ["ProcessingMode"] = "Fast"
};

await serviceProvider.RunPipelineAsync<MyDataPipeline>(parameters);
```

### Creating a Context for Your Own Runner

To run a pipeline through `IPipelineRunner` yourself, create the context with `CreatePipelineContext`. It takes every
service the configuration leaves unset from the container (the error handler, lineage and observability factories,
`ILoggerFactory` and `IPipelineTracer`) and attaches the registered execution observer. A context created with
`new PipelineContext()` gets none of these, so lineage reports, metrics and NPipeline's own logging are silently lost.

```csharp
await using var scope = serviceProvider.CreateAsyncScope();
var runner = scope.ServiceProvider.GetRequiredService<IPipelineRunner>();
await using var context = scope.ServiceProvider.CreatePipelineContext(
    PipelineContextConfiguration.WithCancellation(cancellationToken));
await runner.RunAsync<MyDataPipeline>(context);
```

### Error Handling and Lineage Registration

Register the components that handle failures and record lineage in the same way as nodes:

```csharp
using Microsoft.Extensions.DependencyInjection;
using NPipeline.Extensions.DependencyInjection;

var services = new ServiceCollection();

services.AddNPipeline(builder =>
{
    // Register resilience policies, which decide what happens when an item or a node fails
    builder.AddResiliencePolicy<MyResiliencePolicy>()
           .AddResiliencePolicy<RetryPolicy>(ServiceLifetime.Singleton);

    // Register dead letter sinks for failed items
    builder.AddDeadLetterSink<MyDeadLetterSink>();

    // Register lineage sinks for tracking
    builder.AddLineageSink<MyLineageSink>()
           .AddPipelineLineageSink<MyPipelineLineageSink>();

    // Register lineage sink providers
    builder.AddLineageSinkProvider<MyLineageSinkProvider>();
});
```

Registering a resilience policy makes it available from the container, but doesn't apply it to a pipeline. To apply one, see
[Error Handling with DI](#error-handling-with-di).

## Configuration

### Service Registration Options

The NPipeline service builder provides several options for registering components:

```csharp
services.AddNPipeline(builder =>
{
    // Nodes
    builder.AddNode<TNode>()                    // Transient lifetime
           .AddNode<TNode>(lifetime);           // Specific lifetime

    // Pipeline Definitions
    builder.AddPipeline<TPipeline>()             // Transient lifetime
           .AddPipeline<TPipeline>(lifetime);   // Specific lifetime

    // Resilience Policies
    builder.AddResiliencePolicy<TPolicy>()       // Transient lifetime
           .AddResiliencePolicy<TPolicy>(lifetime); // Specific lifetime

    // Sinks
    builder.AddDeadLetterSink<TSink>()           // Transient lifetime
           .AddDeadLetterSink<TSink>(lifetime)  // Specific lifetime
           .AddLineageSink<TSink>()              // Transient lifetime
           .AddLineageSink<TSink>(lifetime)     // Specific lifetime
           .AddPipelineLineageSink<TSink>()      // Transient lifetime
           .AddPipelineLineageSink<TSink>(lifetime); // Specific lifetime

    // Providers
    builder.AddLineageSinkProvider<TProvider>()  // Transient lifetime
           .AddLineageSinkProvider<TProvider>(lifetime); // Specific lifetime
});
```

### Assembly Scanning Configuration

Assembly scanning automatically discovers and registers these component types:

- **Nodes**: Classes implementing `INode`
- **Pipeline Definitions**: Classes implementing `IPipelineDefinition`
- **Resilience Policies**: Classes implementing `IResiliencePolicy`
- **Sinks**: Classes implementing `IDeadLetterSink`, `ILineageSink`, or `IPipelineLineageSink`
- **Providers**: Classes implementing `IPipelineLineageSinkProvider`

```csharp
// Scan specific assemblies
services.AddNPipeline(builder =>
{
    builder.ScanAssemblies(
        Assembly.GetExecutingAssembly(),
        typeof(ExternalComponent).Assembly);
});

// Or use the direct method
services.AddNPipeline(
    Assembly.GetExecutingAssembly(),
    typeof(ExternalComponent).Assembly);
```

### Lifetime Management

Choose appropriate service lifetimes based on your requirements:

- **Transient**: New instance for every request (default, recommended for most nodes)
- **Scoped**: One instance per scope. `RunPipelineAsync` creates a scope for each run
- **Singleton**: Single instance for the application lifetime

```csharp
services.AddNPipeline(builder =>
{
    // Use Scoped for nodes that share state within one pipeline run
    builder.AddNode<StatefulTransformNode>(ServiceLifetime.Scoped);

    // Use Singleton for stateless, thread-safe nodes
    builder.AddNode<ThreadSafeValidatorNode>(ServiceLifetime.Singleton);

    // Use Transient for lightweight nodes
    builder.AddNode<SimpleTransformNode>(); // Uses default Transient
});
```

## Advanced Usage

### Custom Node with Dependencies

The container supplies a node's constructor parameters:

```csharp
public class MyTransformNode : TransformNode<Input, Output>
{
    private readonly ILogger<MyTransformNode> _logger;
    private readonly IValidationService _validator;

    public MyTransformNode(ILogger<MyTransformNode> logger, IValidationService validator)
    {
        _logger = logger;
        _validator = validator;
    }

    public override ValueTask<Output> TransformAsync(Input item, PipelineContext context, CancellationToken cancellationToken)
    {
        _logger.LogInformation("Processing item: {ItemId}", item.Id);

        if (!_validator.Validate(item))
            throw new ValidationException("Invalid input");

        return ValueTask.FromResult(new Output { ProcessedData = item.Data.ToUpperInvariant() });
    }
}
```

Register the node together with the services that it needs:

```csharp
var services = new ServiceCollection();
services.AddLogging();
services.AddSingleton<IValidationService, ValidationService>();

services.AddNPipeline(builder =>
{
    builder.AddNode<MyTransformNode>();
});
```

### Pipeline with Configuration

A pipeline definition can also take constructor dependencies:

```csharp
public class ConfigurablePipeline : IPipelineDefinition
{
    private readonly IConfiguration _configuration;

    public ConfigurablePipeline(IConfiguration configuration)
    {
        _configuration = configuration;
    }

    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var batchSize = _configuration.GetValue("Pipeline:BatchSize", 100);

        var source = builder.AddSource<DataSourceNode, Input>("source");
        var transform = builder.AddTransform<DataTransformNode, Input, Output>("transform");
        var batch = builder.AddBatcher<Output>("batch", batchSize, TimeSpan.FromSeconds(5));
        var sink = builder.AddSink<DataSinkNode, IReadOnlyCollection<Output>>("sink");

        builder.Connect(source, transform);
        builder.Connect(transform, batch);
        builder.Connect(batch, sink);
    }
}
```

`RunPipelineAsync` creates the definition itself, so it accepts only a definition with a parameterless constructor. To run any other definition, get it from the
container and pass it to the runner:

```csharp
var services = new ServiceCollection();
services.AddSingleton<IConfiguration>(configuration);

services.AddNPipeline(builder =>
{
    builder.AddNode<DataSourceNode>()
           .AddNode<DataTransformNode>()
           .AddNode<DataSinkNode>()
           .AddPipeline<ConfigurablePipeline>(ServiceLifetime.Scoped);
});

await using var serviceProvider = services.BuildServiceProvider();
await using var scope = serviceProvider.CreateAsyncScope();

var pipeline = scope.ServiceProvider.GetRequiredService<ConfigurablePipeline>();
var runner = scope.ServiceProvider.GetRequiredService<IPipelineRunner>();
await using var context = scope.ServiceProvider.CreatePipelineContext();

await runner.RunAsync(pipeline, context);
```

### Error Handling with DI

A resilience policy decides what happens when an item, a stream, or a node fails. This policy records each item failure, and then leaves the decision to the
node's own options:

```csharp
public class RecordFailuresPolicy : ResiliencePolicyBase
{
    private readonly ILogger<RecordFailuresPolicy> _logger;
    private readonly IErrorRepository _errorRepository;

    public RecordFailuresPolicy(ILogger<RecordFailuresPolicy> logger, IErrorRepository errorRepository)
    {
        _logger = logger;
        _errorRepository = errorRepository;
    }

    public override async ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken)
    {
        _logger.LogError(failure.Exception, "Node {NodeId} failed to process an item", failure.NodeId);

        await _errorRepository.LogErrorAsync(failure.NodeId, failure.Exception, cancellationToken);

        return await base.DecideItemFailureAsync(failure, cancellationToken);
    }
}
```

Set the policy by type in the pipeline definition:

```csharp
public class MyDataPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddSource<DataSourceNode, Input>("source");
        var transform = builder.AddTransform<DataTransformNode, Input, Output>("transform");
        var sink = builder.AddSink<DataSinkNode, Output>("sink");

        builder.Connect(source, transform);
        builder.Connect(transform, sink);

        builder.AddResiliencePolicy<RecordFailuresPolicy>();
    }
}
```

Register the policy together with the services that it needs, and run the pipeline:

```csharp
var services = new ServiceCollection();
services.AddLogging();
services.AddScoped<IErrorRepository, ErrorRepository>();

services.AddNPipeline(builder =>
{
    builder.AddNode<DataSourceNode>()
           .AddNode<DataTransformNode>()
           .AddNode<DataSinkNode>()
           .AddPipeline<MyDataPipeline>()
           .AddResiliencePolicy<RecordFailuresPolicy>(ServiceLifetime.Scoped);
});

await using var serviceProvider = services.BuildServiceProvider();

await serviceProvider.RunPipelineAsync<MyDataPipeline>();
```

Each run gets the policy from the container. If you run the pipeline through `IPipelineRunner` yourself, create the context with `CreatePipelineContext`. With
`new PipelineContext()`, the policy doesn't come from the container, so its type needs a parameterless constructor.

The lifetime that you register determines who shares and who disposes the policy:

- **Transient or scoped**: The container creates the policy for the run and disposes it when the run's scope ends.
- **Singleton**: All runs share one policy, so it must be thread-safe if runs overlap. The container disposes it when the service provider is disposed.
- **Not registered**: NPipeline constructs the policy with dependencies from the container, and the run disposes it.

If the policy can't be created, for example because a dependency isn't registered, the run fails before any node starts, with an error that names the policy and
the cause.

To supply a policy for a pipeline that doesn't set its own, pass an instance to the context with `PipelineContextConfiguration.WithResilience(policy)`. A policy
that the pipeline sets for itself takes precedence over the one in the context.

## License

This package is licensed under the [MIT License](LICENSE.txt). You are free to use, modify, and distribute it in personal, open-source, and commercial projects without restriction.
