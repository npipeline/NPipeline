# NPipeline.Connectors.MongoDB

MongoDB connector for NPipeline data pipelines. Provides source and sink nodes for reading from and writing to MongoDB collections with support for filtering,
sorting, projections, custom mapping, multiple write strategies (InsertMany, Upsert, BulkWrite), and change streams.

## Installation

```bash
dotnet add package NPipeline.Connectors.MongoDB
```

## Quick Start

### Reading from MongoDB

This program reads every customer and prints each one. The model needs a parameterless constructor and settable properties. By default, a property maps to the
camel-case form of its name, such as `name` for `Name`. To map a property to another field, such as `_id`, use the `[MongoField]` attribute:

```csharp
using NPipeline.Connectors.MongoDB.Attributes;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Execution;
using NPipeline.Pipeline;

await using var context = new PipelineContext();
await PipelineRunner.Create().RunAsync<ReadCustomersPipeline>(context);

public class Customer
{
    [MongoField("_id")]
    public string Id { get; set; } = "";

    public string Name { get; set; } = "";

    public string Email { get; set; } = "";
}

public class ReadCustomersPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var connectionString = "mongodb://localhost:27017";
        var configuration = new MongoConfiguration
        {
            DatabaseName = "mydb",
            CollectionName = "customers",
            BatchSize = 1000
        };

        var source = builder.AddSource(new MongoSourceNode<Customer>(connectionString, configuration), "customer_source");
        var sink = builder.AddSink<Customer>(customer => Console.WriteLine($"{customer.Name} <{customer.Email}>"), "console_sink");

        builder.Connect(source, sink);
    }
}
```

### Writing to MongoDB

This pipeline inserts each customer, or replaces the document that has the same `_id`. It uses the `Customer` class from the previous example:

```csharp
public class WriteCustomersPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var connectionString = "mongodb://localhost:27017";
        var configuration = new MongoConfiguration
        {
            DatabaseName = "mydb",
            CollectionName = "customers",
            WriteStrategy = MongoWriteStrategy.Upsert,
            UpsertKeyFields = ["_id"]
        };

        var customers = new[]
        {
            new Customer { Id = "c1", Name = "Ana", Email = "ana@example.com" },
            new Customer { Id = "c2", Name = "Ben", Email = "ben@example.com" }
        };

        var source = builder.AddSource(() => customers, "customers");
        var sink = builder.AddSink(new MongoSinkNode<Customer>(connectionString, configuration), "customer_sink");

        builder.Connect(source, sink);
    }
}
```

> **Important:** `UpsertKeyFields` takes the names of top-level document fields, not of .NET properties. For example, the default mapper writes an `Id` property to
> the `id` field unless you map it to `_id`. If a document lacks any of the key fields, or if they're all null, the sink throws a `MongoWriteException` and writes
> nothing from that batch. If you set `ContinueOnError`, the sink instead passes the error to `DocumentErrorHandler` and skips that document.

### Watching MongoDB Changes with Change Streams

Change streams need a replica set or a sharded cluster. This pipeline runs until you cancel it, and prints each change to the `customers` collection. The
`mapper` parameter converts a change to your own type:

```csharp
using NPipeline.Connectors.MongoDB.Mapping;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Pipeline;

public class CustomerChange
{
    public string Id { get; set; } = "";

    public string OperationType { get; set; } = "";

    public Customer? Customer { get; set; }
}

public class WatchCustomersPipeline : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var changes = new MongoChangeStreamSourceNode<CustomerChange>(
            "mongodb://localhost:27017",
            databaseName: "mydb",
            collectionName: "customers",
            mapper: change => new CustomerChange
            {
                Id = change.DocumentId?.ToString() ?? "",
                OperationType = change.OperationType.ToString(),

                // A delete has no document.
                Customer = change.FullDocument is null
                    ? null
                    : MongoDocumentMapper.Map<Customer>(new MongoRow(change.FullDocument))
            });

        var source = builder.AddSource(changes, "change_stream_source");
        var sink = builder.AddSink<CustomerChange>(change => Console.WriteLine($"{change.OperationType}: {change.Id}"), "console_sink");

        builder.Connect(source, sink);
    }
}
```

If you leave out `mapper`, the node maps the changed document itself to your type, and a delete fails because it has no document.

## Features

- **Source Node** - Read documents from MongoDB collections with filtering, sorting, and projections
- **Change Stream Source Node** - Monitor collection changes in real-time for CDC (Change Data Capture) scenarios
- **Sink Node** - Write documents to MongoDB collections with multiple strategies
- **Write Strategies** - InsertMany or BulkWrite for inserts, Upsert for idempotent updates
- **Duplicate Key Handling** - Fail on a key conflict, ignore the duplicate, or overwrite the existing document
- **Custom Mapping** - Custom mappers for complex transformations between BSON and .NET types
- **Batch Operations** - Configurable batch sizes for optimal throughput
- **Filter & Projection** - Native MongoDB filter and projection support
- **Read Preferences** - Configurable read preferences for replica set routing
- **Connection Pooling** - Built-in connection pooling through MongoDB.Driver
- **Streaming** - Memory-efficient streaming for large result sets
- **Checkpoints** - Start a run where the previous one stopped

## Configuration Options

### MongoConfiguration

The `MongoConfiguration` class provides configuration options:

| Property                | Type                  | Default    | Description                                     |
|-------------------------|-----------------------|------------|-------------------------------------------------|
| `ConnectionString`      | `string`              | `""`       | Obsolete. Has no effect. Pass the connection string or client to the node's constructor |
| `DatabaseName`          | `string`              | *required* | MongoDB database name                           |
| `CollectionName`        | `string`              | *required* | MongoDB collection name                         |
| `BatchSize`             | `int`                 | 1000       | Batch size for reading documents                |
| `NoCursorTimeout`       | `bool`                | false      | Disable cursor timeout for long-running queries |
| `ReadPreference`        | `ReadPreferenceMode?` | null       | Read preference mode for the source's queries (Primary, Secondary, etc.). See [Client settings](#client-settings) |
| `CommandTimeoutSeconds` | `int`                 | 30         | Client timeout in seconds. See [Client settings](#client-settings) |
| `StreamResults`         | `bool`                | true       | Obsolete. Has no effect. The source always streams |
| `WriteStrategy`         | `MongoWriteStrategy`  | BulkWrite  | Write strategy (InsertMany, Upsert, BulkWrite)  |
| `WriteBatchSize`        | `int`                 | 1000       | Batch size for write operations                 |
| `OrderedWrites`         | `bool`                | false      | Execute writes in order                         |
| `OnDuplicate`           | `OnDuplicateAction`   | Fail       | Action on duplicate key. See [OnDuplicateAction](#onduplicateaction) |
| `UpsertKeyFields`       | `string[]`            | `["_id"]`  | Top-level document fields that identify the document to replace, for upserts and for `OnDuplicate = Overwrite` |
| `Resilience`            | `Resilience`          | `MongoConnectorResilience.Default` | How the sink retries a batch. See [Resilience](#resilience) |
| `CheckpointStrategy`    | `CheckpointStrategy`  | None       | How the source resumes: `None`, `Offset`, `KeyBased`, or `InMemory`. See [Checkpoints](#checkpoints) |
| `CheckpointOffsetField` | `string?`             | null       | Field that the `Offset` strategy orders and resumes by |
| `CheckpointKeyFields`   | `string[]?`           | null       | Fields that the `KeyBased` strategy orders and resumes by |
| `CheckpointStorage`     | `ICheckpointStorage?` | null       | Where the source keeps checkpoints              |
| `CheckpointFilePath`    | `string?`             | null       | Directory for checkpoint files, if `CheckpointStorage` isn't set |
| `CheckpointCollectionName` | `string`           | `"pipeline_checkpoints"` | Collection for checkpoints, if neither `CheckpointStorage` nor `CheckpointFilePath` is set |
| `CheckpointSaving`      | `CheckpointSaving`    | WhenRunSucceeds | When the source saves a checkpoint with `AtLeastOnce`: `WhenRunSucceeds` or `WhileReading` |
| `CheckpointInterval`    | `CheckpointIntervalConfiguration` | 100 documents or 10 seconds | How often the source saves a checkpoint with `WhileReading` or `AtMostOnce` |
| `DeliverySemantic`      | `DeliverySemantic`    | AtLeastOnce | `AtLeastOnce` or `AtMostOnce`. Applies only with a checkpoint strategy |

### Client settings

`ReadPreference` applies to every `MongoSourceNode<T>`, and takes precedence over the read preference of the node's client or connection string. It doesn't affect sinks,
because MongoDB sends writes to the primary.

`CommandTimeoutSeconds` limits how long the client takes to select a server, to connect, and to complete each network read or write. A timeout belongs to the
client, so where you set it depends on how the node gets its client:

- **Connection string or storage URI** - Set it in the node's configuration. It then takes precedence over the timeouts in the connection string. If you don't set
  it, the node uses the timeouts in the connection string, or the driver's defaults, which don't limit how long a write takes.
- **Shared connection pool** - Set it in `MongoConnectorOptions.DefaultConfiguration` when you call `AddMongoConnector`. The pool always applies it, including the
  default of 30 seconds, so it replaces any timeouts in the connection string.
- **Your own `IMongoClient`** - Set the timeouts on that client. The node doesn't change them.

### MongoWriteStrategy

The `MongoWriteStrategy` enum specifies the write operation mode:

- **InsertMany** - Uses `insertMany()` for new documents. `OnDuplicate` decides what happens to duplicates
- **Upsert** - Uses `replaceOne()` with upsert enabled (idempotent, updates existing documents). `OnDuplicate` has no effect
- **BulkWrite** - Uses `bulkWrite()` for new documents (default). `OnDuplicate` decides what happens to duplicates

### OnDuplicateAction

The `OnDuplicateAction` enum specifies how the InsertMany and BulkWrite strategies handle duplicate key conflicts:

- **Fail** - Throw an exception (default)
- **Ignore** - Keep the existing document, skip the duplicate, and write the rest of the batch. Any other write error in the batch, such as a document that fails
  schema validation, still throws an exception. With `OrderedWrites = true`, each duplicate costs an extra round trip to the server, so if you expect many
  duplicates, keep the default of `false`
- **Overwrite** - Replace the whole existing document, or insert the document if there isn't one. The sink finds the existing document by `UpsertKeyFields`, as the
  Upsert strategy does, so every document must contain those fields. A conflict on any other unique index throws an exception. To match on something else, pass an
  `upsertFilterBuilder` to the sink

## Resilience

The sink and the change stream source retry through [NResilience](https://github.com/nresilience/NResilience). The
`Resilience` property configures each one.

**Sink.** `MongoConfiguration.Resilience` defaults to `MongoConnectorResilience.Default`, which does the following:

- Makes up to four attempts per batch (three retries), the same count as the old `MaxRetryAttempts = 3`.
- Retries connection failures, server selection timeouts, and server errors that MongoDB marks as retryable (the
  `RetryableWriteError` label, primary step-downs, shutdowns, and network errors). An error labelled
  `SystemOverloadedError` takes the longer throttled backoff. Other errors, including authorization failures and
  duplicate keys, are not retried.
- Waits with exponential backoff and full jitter, from 1 second up to 30 seconds.
- Has no attempt timeout and no overall deadline, because a large batch can take a long time. The driver's own
  server selection and socket timeouts still bound each command.

A retried write never duplicates documents. The sink maps each batch once and gives every inserted document an `_id`
before the first attempt, so each attempt sends the same documents. If an earlier attempt was applied but its reply
was lost, the retry finds those documents already there: with `OnDuplicate = Ignore` they are skipped, and with
`OnDuplicate = Fail` the sink reports a duplicate key instead of writing them twice. A bulk write that reported write
errors, which means part of it may already be applied, is never retried. Upserts and `OnDuplicate = Overwrite` replace
by key, so a retry of either is harmless.

**Change stream.** `MongoChangeStreamConfiguration.Resilience` defaults to `MongoConnectorResilience.ChangeStream`: up
to four attempts to open the stream, with backoff from 2 seconds up to 30 seconds. Only the open is retried. Once the
stream is open, the driver resumes it by itself after a resumable error (a network error, a primary step-down, and
similar), from the last change it returned, so nothing is emitted twice. A failure the driver can't resume ends the
stream with that exception. The node's `ResumeToken` then holds the token of the last change it emitted, and opening
the same node again resumes after it.

To change a setting, derive a policy with a `with` expression. To turn retries off, use `Resilience.None`:

```csharp
var config = new MongoConfiguration
{
    DatabaseName = "shop",
    CollectionName = "orders",
    Resilience = MongoConnectorResilience.Default with { Attempts = 6 },
};
```

The driver's retryable writes and reads (`retryWrites` and `retryReads` in the connection string, on by default) stay
on. They retry a single command once, immediately, and the server discards a retried write it already applied, so
they are part of the protocol's exactly-once machinery rather than a second retry policy. The connector's policy
handles what they can't: outages longer than one immediate retry, with backoff in between.

## Advanced Usage

### Custom Filtering and Sorting

Pass MongoDB filter and sort definitions to the source node:

```csharp
using MongoDB.Bson;
using MongoDB.Driver;

var filter = Builders<BsonDocument>.Filter.Eq("status", "active");
var sort = Builders<BsonDocument>.Sort.Descending("created_at");

var source = new MongoSourceNode<Customer>(
    connectionString,
    configuration,
    filter: filter,
    sort: sort
);
```

### Custom Mapping

To control how a document becomes an object, pass a mapper function. `MongoRow`, in the `NPipeline.Connectors.MongoDB.Mapping` namespace, reads the document's
fields:

```csharp
var source = new MongoSourceNode<CustomerDto>(
    connectionString,
    configuration,
    customMapper: row => new CustomerDto
    {
        Id = row.Get<string>("_id"),
        Name = row.Get<string>("name"),
        Email = row.Get<string>("email"),
        CreatedAt = row.Get<DateTime>("created_at")
    }
);
```

### Checkpoints

By default, every run reads every document. To make a run start where the previous one stopped, set a `CheckpointStrategy`:

```csharp
using NPipeline.Connectors.Configuration;

var configuration = new MongoConfiguration
{
    DatabaseName = "mydb",
    CollectionName = "customers",
    CheckpointStrategy = CheckpointStrategy.Offset,
    CheckpointOffsetField = "updated_at"
};

var source = new MongoSourceNode<Customer>(connectionString, configuration);
```

- Use fields whose value only grows, and create an index on them followed by `_id`, such as `{ updated_at: 1, _id: 1 }`. The source reads documents in that
  order, and fails if you pass a different `sort`.
- The source keeps checkpoints in `CheckpointStorage`, in the `CheckpointFilePath` directory, or else in the `CheckpointCollectionName` collection of the
  database that it reads.
- With `DeliverySemantic.AtLeastOnce`, the source saves the checkpoint when the run succeeds. After a failed run, the next run reads the same documents again and
  never misses one. With `AtMostOnce`, it can miss some but never repeats one.
- `CheckpointStrategy.Cursor`, `CheckpointStrategy.CDC`, and `DeliverySemantic.ExactlyOnce` throw a `NotSupportedException`.

To resume a long read near where it failed, set `CheckpointSaving = CheckpointSaving.WhileReading`.

> [!WARNING]
> With `WhileReading`, a failed run can lose documents that a batching, buffering, or parallel node still held, and `MongoSinkNode<T>` writes in batches. Use it only
> when every node finishes a document before it asks for the next one, or when you can accept missing some documents.

For more information, see [MongoDB connector: Checkpoints](https://docs.npipeline.net/connectors/mongodb#checkpoints).

### Dependency Injection Integration

`AddMongoConnector` registers a shared connection pool, `MongoSourceNodeFactory`, and `MongoSinkNodeFactory`. Take the factories as constructor parameters of your
pipeline definition:

```csharp
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.DependencyInjection;
using NPipeline.Pipeline;

public class ArchiveCustomersPipeline(MongoSourceNodeFactory sources, MongoSinkNodeFactory sinks) : IPipelineDefinition
{
    public void Define(PipelineBuilder builder, PipelineContext context)
    {
        var source = builder.AddSource(sources.Create<Customer>("customers", "mydb"), "customer_source");
        var sink = builder.AddSink(
            sinks.Create<Customer>("customers_archive", "mydb", MongoWriteStrategy.Upsert), "archive_sink");

        builder.Connect(source, sink);
    }
}
```

Register the connector and the pipeline, and then run the pipeline that the container creates:

```csharp
var services = new ServiceCollection();

services.AddMongoConnector(options =>
{
    options.DefaultConnectionString = "mongodb://localhost:27017";
});
services.AddTransient<ArchiveCustomersPipeline>();

await using var serviceProvider = services.BuildServiceProvider();
var pipeline = serviceProvider.GetRequiredService<ArchiveCustomersPipeline>();

await using var context = new PipelineContext();
await PipelineRunner.Create().RunAsync(pipeline, context);
```

## Requirements

- **.NET 8.0, 9.0, or 10.0**
- **MongoDB 4.0+** (4.4+ for change streams)
- **MongoDB.Driver 3.6.0+** (automatically included as a dependency)
- **NPipeline.Connectors** (automatically included as a dependency)

## Related Packages

- **[NPipeline](https://www.nuget.org/packages/NPipeline)** - Core pipeline framework
- **[NPipeline.Connectors](https://www.nuget.org/packages/NPipeline.Connectors)** - Storage abstractions and base connectors

## License

This package is licensed under the [Business Source License 1.1](LICENSE.txt).

**Free for non-production use.** Production use is free for organizations with 4 or fewer developers and annual revenue of $5M AUD or less. Larger organizations require a [commercial license](https://npipeline.com). This license automatically converts to MIT two years after each release.
