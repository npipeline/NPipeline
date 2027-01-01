---
title: "MongoDB Connector"
description: "Read from and write to MongoDB collections with change streams, bulk writes, and upserts."
order: 11
---

# MongoDB Connector

The `NPipeline.Connectors.MongoDB` package provides source and sink nodes for MongoDB. Supports filtered/sorted reads, change stream sources for real-time processing, bulk writes, and upserts.

## Installation

```bash
dotnet add package NPipeline.Connectors.MongoDB
```

**Dependencies:** [MongoDB.Driver](https://www.nuget.org/packages/MongoDB.Driver) 3.x

## Source Node - `MongoSourceNode<T>`

Reads documents from a collection with optional filter, sort, and projection.

### Constructors

```csharp
// Connection string
public MongoSourceNode(
    string connectionString,
    MongoConfiguration configuration,
    FilterDefinition<BsonDocument>? filter = null,
    SortDefinition<BsonDocument>? sort = null,
    ProjectionDefinition<BsonDocument>? projection = null,
    Func<MongoRow, T>? customMapper = null)

// IMongoClient (recommended for DI)
public MongoSourceNode(
    IMongoClient client,
    MongoConfiguration configuration,
    FilterDefinition<BsonDocument>? filter = null,
    SortDefinition<BsonDocument>? sort = null,
    ProjectionDefinition<BsonDocument>? projection = null,
    Func<MongoRow, T>? customMapper = null)

// Storage URI
public MongoSourceNode(
    StorageUri uri,
    MongoConfiguration configuration,
    FilterDefinition<BsonDocument>? filter = null,
    SortDefinition<BsonDocument>? sort = null,
    ProjectionDefinition<BsonDocument>? projection = null,
    Func<MongoRow, T>? customMapper = null,
    IDatabaseConnectionProvider? connectionProvider = null)
```

The storage URI constructor gets the connection string from an `IDatabaseConnectionProvider` (in `NPipeline.Connectors.Database`),
defaulting to `MongoDatabaseConnectionProvider` when `connectionProvider` is omitted. It fills in `DatabaseName` and
`CollectionName` in `configuration` from the URI where they aren't already set.

### Example

```csharp
var connectionString = "mongodb://localhost:27017";

var config = new MongoConfiguration
{
    DatabaseName = "orders",
    CollectionName = "pending"
};

var source = new MongoSourceNode<Order>(
    connectionString,
    config,
    filter: Builders<BsonDocument>.Filter.Eq("status", "pending"),
    sort: Builders<BsonDocument>.Sort.Descending("created_at"));
```

### Checkpoints

By default, every run reads every document. To make a run start where the previous one stopped, set a
`CheckpointStrategy`:

```csharp
var config = new MongoConfiguration
{
    DatabaseName = "shop",
    CollectionName = "orders",
    CheckpointStrategy = CheckpointStrategy.Offset,
    CheckpointOffsetField = "updated_at"
};

var source = new MongoSourceNode<Order>(connectionString, config);
```

The source supports the following strategies:

| Strategy | Resumes after the last value of |
|----------|---------------------------------|
| `None` | Nothing. Every run reads every document |
| `Offset` | `CheckpointOffsetField` |
| `KeyBased` | `CheckpointKeyFields`, most significant field first |
| `InMemory` | `CheckpointKeyFields` if it's set, then `CheckpointOffsetField`, or else `_id`. Unless you set `CheckpointStorage`, the checkpoint belongs to the source node, so only the same node instance resumes |

`Cursor` and `CDC` throw a `NotSupportedException`. To read changes, use
[`MongoChangeStreamSourceNode<T>`](#change-stream-source---mongochangestreamsourcenodet).

- **Order.** The source reads documents in ascending order of the checkpoint fields, and then of `_id`, so documents that
  share a value aren't skipped. If you pass a `sort` that differs from this order, the read fails.
- **Index.** Create an index on the checkpoint fields followed by `_id`, such as `{ updated_at: 1, _id: 1 }`. A later run
  then reads only the new documents. Without the index, MongoDB scans and sorts the whole collection on every run.
- **Fields.** Use fields whose value only grows. If a document arrives later with a lower value than the checkpoint, the
  source doesn't read it. To use a nested field, give its dotted path. A field that holds an array fails the read, and so
  does a projection that removes a checkpoint field or `_id`.
- **Storage.** The source keeps checkpoints in `CheckpointStorage` if it's set, then in the `CheckpointFilePath` directory,
  or else in the `CheckpointCollectionName` collection of the database that it reads. To use that collection, the source
  needs permission to write to it. To keep checkpoints in another MongoDB database, pass a `MongoCheckpointStorage`.
- **Keys.** A checkpoint is stored under the node's ID, the node's type, and the names of the database and collection, so a
  renamed node starts again. If two pipelines read the same collection from nodes with the same ID, give each pipeline
  its own storage or `CheckpointCollectionName`. Otherwise, each pipeline skips the documents that the other one read.
- **Starting again.** To read from the start, delete the checkpoint, for example with `CheckpointStorage.DeleteAsync`. If
  you change the checkpoint fields, the source fails until you delete the checkpoint or restore the fields.

`DeliverySemantic` decides which documents the next run reads after a run that fails or is cancelled:

- **`AtLeastOnce`** (default) - The source saves the checkpoint once, when it has read the last document and the run has
  succeeded, so every sink has written its documents. The next run reads the same documents again and never misses one, so
  use a sink that can repeat a write safely, such as an upsert. If a node stops reading early, the checkpoint doesn't move.
- **`AtMostOnce`** - The source saves a checkpoint before it hands documents on. The next run never repeats a document, but can
  miss as many as one save covers: `CheckpointInterval.RowCountInterval` documents, up to one cursor batch.
- **`ExactlyOnce`** - Throws a `NotSupportedException`.

If the source can't save a checkpoint, the run fails.

#### Save checkpoints while reading

With `AtLeastOnce`, if a long read fails, the next run starts it again. To resume near where it stopped instead, save
checkpoints while reading:

```csharp
config.CheckpointSaving = CheckpointSaving.WhileReading;
config.CheckpointInterval = new CheckpointIntervalConfiguration
{
    RowCountInterval = 10_000,
    TimeInterval = TimeSpan.FromMinutes(1)
};
```

The source then saves a checkpoint every `CheckpointInterval`, and when the run succeeds. Each save is a write to the storage,
so avoid short intervals for a large collection.

> [!WARNING]
> With `WhileReading`, a failed run can lose documents. The source runs ahead of nodes that batch, buffer, or work in
> parallel, and `MongoSinkNode<T>` writes in batches. A saved checkpoint can be past documents that such a node still holds,
> and if the run then fails, no later run reads them. Use it only when every node finishes a document before it asks for the
> next one, or when you can accept missing some documents.

## Change Stream Source - `MongoChangeStreamSourceNode<T>`

Listens to real-time changes on a collection (requires a MongoDB replica set).

```csharp
var changeSource = new MongoChangeStreamSourceNode<Order>(
    connectionString,
    databaseName: "orders",
    collectionName: "pending",
    operationTypes: [MongoChangeStreamOperationType.Insert, MongoChangeStreamOperationType.Update]);
```

## Sink Node - `MongoSinkNode<T>`

| Strategy | Description | Best For |
|----------|-------------|----------|
| `InsertMany` | Inserts with `InsertMany` | Append-only |
| `BulkWrite` (default) | Inserts with `BulkWrite` | Most workloads |
| `Upsert` | `ReplaceOne` with upsert | Idempotent writes |

### Constructors

```csharp
// Connection string
public MongoSinkNode(
    string connectionString,
    MongoConfiguration configuration,
    Func<T, BsonDocument>? documentMapper = null,
    Func<T, FilterDefinition<BsonDocument>>? upsertFilterBuilder = null)

// IMongoClient (recommended for DI)
public MongoSinkNode(
    IMongoClient client,
    MongoConfiguration configuration,
    Func<T, BsonDocument>? documentMapper = null,
    Func<T, FilterDefinition<BsonDocument>>? upsertFilterBuilder = null)

// Storage URI
public MongoSinkNode(
    StorageUri uri,
    MongoConfiguration configuration,
    Func<T, BsonDocument>? documentMapper = null,
    Func<T, FilterDefinition<BsonDocument>>? upsertFilterBuilder = null,
    IDatabaseConnectionProvider? connectionProvider = null)
```

### Example: Upsert

This sink replaces the document that has the same `orderId`, or inserts the order if there isn't one:

```csharp
var config = new MongoConfiguration
{
    DatabaseName = "orders",
    CollectionName = "processed",
    WriteStrategy = MongoWriteStrategy.Upsert,
    UpsertKeyFields = ["orderId"]
};

var sink = new MongoSinkNode<ProcessedOrder>(connectionString, config);
```

`UpsertKeyFields` takes the names of top-level document fields, not of .NET properties. The default mapper writes an
`OrderId` property to the `orderId` field. If a document lacks any of the key fields, or if they're all null, the sink
throws a `MongoWriteException` and writes nothing from that batch. If you set `ContinueOnError`, the sink instead passes
the error to `DocumentErrorHandler` and skips that document.

To build the filter yourself, pass an `upsertFilterBuilder`. The sink then ignores `UpsertKeyFields`:

```csharp
var sink = new MongoSinkNode<ProcessedOrder>(
    connectionString,
    config,
    upsertFilterBuilder: item =>
        Builders<BsonDocument>.Filter.Eq("orderId", item.OrderId));
```

### Duplicate keys

`OnDuplicate` decides what the `InsertMany` and `BulkWrite` strategies do with a document whose key already exists. The
`Upsert` strategy doesn't use it.

| Action | Behavior |
|--------|----------|
| `Fail` (default) | Throws a `MongoWriteException`. |
| `Ignore` | Keeps the existing document, skips the duplicate, and writes the rest of the batch. Any other write error in the batch still throws. |
| `Overwrite` | Replaces the whole existing document, or inserts the document if there isn't one. |

- With `Ignore` and `OrderedWrites = true`, each duplicate costs an extra round trip to the server. If you expect many
  duplicates, keep the default of `false`.
- `Overwrite` finds the existing document by `UpsertKeyFields`, or by the `upsertFilterBuilder` if you pass one. Every
  document must contain the key fields, as for an upsert. A conflict on any other unique index throws.

## Configuration

| Property | Type | Default | Description |
|----------|------|---------|-------------|
| `ConnectionString` | `string` | `""` | Obsolete. Has no effect. Pass the connection string or client to the node's constructor |
| `DatabaseName` | `string` | `""` | Database name (required) |
| `CollectionName` | `string` | `""` | Collection name (required) |
| `BatchSize` | `int` | `1000` | Read batch (cursor) size |
| `NoCursorTimeout` | `bool` | `false` | Disable cursor timeout for long reads |
| `ReadPreference` | `ReadPreferenceMode?` | `null` | Read preference for the source's queries (Primary, Secondary, etc.). See [Client settings](#client-settings) |
| `CommandTimeoutSeconds` | `int` | `30` | Client timeout in seconds. See [Client settings](#client-settings) |
| `StreamResults` | `bool` | `true` | Obsolete. Has no effect. The source always streams |
| `WriteStrategy` | `MongoWriteStrategy` | `BulkWrite` | `InsertMany`, `BulkWrite`, or `Upsert` |
| `WriteBatchSize` | `int` | `1000` | Write batch size |
| `OrderedWrites` | `bool` | `false` | Execute writes in order |
| `UpsertKeyFields` | `string[]` | `["_id"]` | Top-level document fields that identify the document to replace |
| `OnDuplicate` | `OnDuplicateAction` | `Fail` | `Fail`, `Ignore`, or `Overwrite`. See [Duplicate keys](#duplicate-keys) |
| `Resilience` | `Resilience` | `MongoConnectorResilience.Default` | How the sink retries a batch. See [Resilience](#resilience) |
| `ContinueOnError` | `bool` | `false` | Skip a document that can't be prepared for writing, and pass the error to `DocumentErrorHandler` |
| `CheckpointStrategy` | `CheckpointStrategy` | `None` | How the source resumes: `None`, `Offset`, `KeyBased`, or `InMemory`. See [Checkpoints](#checkpoints) |
| `CheckpointOffsetField` | `string?` | `null` | Field that the `Offset` strategy orders and resumes by |
| `CheckpointKeyFields` | `string[]?` | `null` | Fields that the `KeyBased` strategy orders and resumes by |
| `CheckpointStorage` | `ICheckpointStorage?` | `null` | Where the source keeps checkpoints |
| `CheckpointFilePath` | `string?` | `null` | Directory for checkpoint files, if `CheckpointStorage` isn't set |
| `CheckpointCollectionName` | `string` | `"pipeline_checkpoints"` | Collection for checkpoints, if neither `CheckpointStorage` nor `CheckpointFilePath` is set |
| `CheckpointSaving` | `CheckpointSaving` | `WhenRunSucceeds` | When the source saves a checkpoint with `AtLeastOnce`: `WhenRunSucceeds` or `WhileReading` |
| `CheckpointInterval` | `CheckpointIntervalConfiguration` | 100 documents or 10 seconds | How often the source saves a checkpoint with `WhileReading` or `AtMostOnce` |
| `DeliverySemantic` | `DeliverySemantic` | `AtLeastOnce` | `AtLeastOnce` or `AtMostOnce`. Applies only with a checkpoint strategy |

The checkpoint settings and `DeliverySemantic` apply to `MongoSourceNode<T>`. They don't change what a sink does.

### Client settings

`ReadPreference` applies to every `MongoSourceNode<T>`, and takes precedence over the read preference of the node's client or
connection string. It doesn't affect sinks, because MongoDB sends writes to the primary.

`CommandTimeoutSeconds` limits how long the client takes to select a server, to connect, and to complete each network
read or write. A timeout belongs to the client, so where you set it depends on how the node gets its client:

- **Connection string or storage URI** - Set it in the node's configuration. It then takes precedence over the timeouts
  in the connection string. If you don't set it, the node uses the timeouts in the connection string, or the driver's
  defaults, which don't limit how long a write takes.
- **Shared connection pool** - Set it in `MongoConnectorOptions.DefaultConfiguration` when you call `AddMongoConnector`.
  The pool always applies it, including the default of 30 seconds, so it replaces any timeouts in the connection string.
- **Your own `IMongoClient`** - Set the timeouts on that client. The node doesn't change them.

## Resilience

The sink and the change stream source retry through [NResilience](https://github.com/nresilience/NResilience). The
`Resilience` property configures each one.

**Sink.** `MongoConfiguration.Resilience` defaults to `MongoConnectorResilience.Default`, which does the following:

- Makes up to four attempts per batch (three retries).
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

## Dependency Injection

```csharp
services.AddMongoConnector(options =>
{
    options.DefaultConnectionString = "mongodb://localhost:27017";

    // Settings for the pool's clients. Nodes don't inherit the rest of this configuration.
    options.DefaultConfiguration = new MongoConfiguration { CommandTimeoutSeconds = 60 };
});

services.AddMongoConnection("analytics", "mongodb://analytics-cluster:27017");
```

## Attribute Mapping

### `[MongoCollection]`

Records the collection name for a type. The nodes don't read it, so you still need to set `CollectionName`:

```csharp
[MongoCollection("orders")]
public class Order { ... }
```

### `[MongoField]`

Maps a C# property to a MongoDB field name:

```csharp
public class Customer
{
    [MongoField("_id")]
    public string Id { get; set; } = "";

    [MongoField("first_name")]
    public string FirstName { get; set; } = "";

    [MongoField("last_name")]
    public string LastName { get; set; } = "";

    [IgnoreColumn]
    public string FullName => $"{FirstName} {LastName}";
}
```

### Custom Row Mappers

For complete control over mapping:

```csharp
var source = new MongoSourceNode<Order>(connectionString, config,
    customMapper: row => new Order
    {
        Id = row.Get<string>("_id"),
        Customer = row.Get<string>("customer"),
        Amount = row.Get<decimal>("amount")
    });
```

## Performance

### Read Tuning

| Property | Default | Description |
|----------|---------|-------------|
| `BatchSize` | 1000 | Cursor batch size - rows fetched per round-trip |
| `NoCursorTimeout` | `false` | Disable cursor timeout for long-running reads |
| `ReadPreference` | `null` | `Primary`, `Secondary`, `PrimaryPreferred`, etc. |

### Write Strategy Comparison

| Strategy | Throughput | Latency | Best For |
|----------|-----------|---------|----------|
| `InsertMany` | High | Low | Append-only workloads |
| `BulkWrite` | High | Low | General-purpose inserts |
| `Upsert` | Medium | Medium | Idempotent writes |

### Best Practices

1. **Use `BulkWrite`** as the default for inserts
2. **Use `Upsert`** for idempotent pipelines with natural keys
3. **Set `NoCursorTimeout = true`** for long-running reads
4. **Use `ReadPreference.Secondary`** to offload reads from the primary
5. **Create a unique index on `UpsertKeyFields`** (other than `_id`) - without an index, every upsert scans the collection
6. **Use `IMongoClient` via DI** - the driver manages connection pooling internally

## Testing with Testcontainers

```csharp
var container = new MongoDbBuilder("mongo:8").Build();
await container.StartAsync();

var config = new MongoConfiguration
{
    DatabaseName = "test",
    CollectionName = "orders"
};

var source = new MongoSourceNode<Order>(container.GetConnectionString(), config);
```

## Next Steps

- [Cosmos DB Connector](cosmos.md) - Azure Cosmos DB with MongoDB API support
- [Error Handling](../error-handling/index.md) - retry strategies for database errors
