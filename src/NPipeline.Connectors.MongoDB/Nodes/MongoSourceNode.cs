using System.Runtime.CompilerServices;
using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.Configuration;
using NPipeline.Connectors.Database;
using NPipeline.Connectors.MongoDB.Checkpointing;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Connection;
using NPipeline.Connectors.MongoDB.Exceptions;
using NPipeline.Connectors.MongoDB.Mapping;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.StorageProviders.Models;

namespace NPipeline.Connectors.MongoDB.Nodes;

/// <summary>
///     A MongoDB source node that reads documents from a MongoDB collection and emits them as typed objects.
/// </summary>
/// <typeparam name="T">The type of objects emitted by this source.</typeparam>
public class MongoSourceNode<T> : SourceNode<T>, IAsyncDisposable
    where T : class, new()
{
    private readonly IMongoClient? _client;
    private readonly MongoConfiguration _configuration;
    private readonly string? _connectionString;
    private readonly Func<MongoRow, T>? _customMapper;
    private readonly FilterDefinition<BsonDocument>? _filter;
    private readonly ProjectionDefinition<BsonDocument>? _projection;
    private readonly SortDefinition<BsonDocument>? _sort;
    private readonly IDatabaseConnectionProvider? _connectionProvider;
    private readonly StorageUri? _storageUri;
    private IAsyncCursor<BsonDocument>? _cursor;
    private InMemoryCheckpointStorage? _inMemoryCheckpoints;

    private IMongoClient? _ownedClient;

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoSourceNode{T}" /> class using a connection string.
    /// </summary>
    /// <param name="connectionString">The MongoDB connection string.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="filter">Optional filter definition.</param>
    /// <param name="sort">Optional sort definition.</param>
    /// <param name="projection">Optional projection definition.</param>
    /// <param name="customMapper">Optional custom mapper function.</param>
    public MongoSourceNode(
        string connectionString,
        MongoConfiguration configuration,
        FilterDefinition<BsonDocument>? filter = null,
        SortDefinition<BsonDocument>? sort = null,
        ProjectionDefinition<BsonDocument>? projection = null,
        Func<MongoRow, T>? customMapper = null)
    {
        _connectionString = connectionString ?? throw new ArgumentNullException(nameof(connectionString));
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _filter = filter;
        _sort = sort;
        _projection = projection;
        _customMapper = customMapper;

        ValidateSourceSettings();
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoSourceNode{T}" /> class using an existing MongoDB client.
    /// </summary>
    /// <param name="client">The MongoDB client.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="filter">Optional filter definition.</param>
    /// <param name="sort">Optional sort definition.</param>
    /// <param name="projection">Optional projection definition.</param>
    /// <param name="customMapper">Optional custom mapper function.</param>
    public MongoSourceNode(
        IMongoClient client,
        MongoConfiguration configuration,
        FilterDefinition<BsonDocument>? filter = null,
        SortDefinition<BsonDocument>? sort = null,
        ProjectionDefinition<BsonDocument>? projection = null,
        Func<MongoRow, T>? customMapper = null)
    {
        _client = client ?? throw new ArgumentNullException(nameof(client));
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _filter = filter;
        _sort = sort;
        _projection = projection;
        _customMapper = customMapper;

        ValidateSourceSettings();
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoSourceNode{T}" /> class using a storage URI.
    /// </summary>
    /// <param name="uri">The storage URI.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="filter">Optional filter definition.</param>
    /// <param name="sort">Optional sort definition.</param>
    /// <param name="projection">Optional projection definition.</param>
    /// <param name="customMapper">Optional custom mapper function.</param>
    /// <param name="connectionProvider">The connection provider used to open the connection. Defaults to the MongoDB provider.</param>
    public MongoSourceNode(
        StorageUri uri,
        MongoConfiguration configuration,
        FilterDefinition<BsonDocument>? filter = null,
        SortDefinition<BsonDocument>? sort = null,
        ProjectionDefinition<BsonDocument>? projection = null,
        Func<MongoRow, T>? customMapper = null,
        IDatabaseConnectionProvider? connectionProvider = null)
    {
        _storageUri = uri ?? throw new ArgumentNullException(nameof(uri));
        _configuration = configuration ?? throw new ArgumentNullException(nameof(configuration));
        _connectionProvider = connectionProvider ?? new MongoDatabaseConnectionProvider();
        _filter = filter;
        _sort = sort;
        _projection = projection;
        _customMapper = customMapper;

        ApplyStorageUriDefaults(_storageUri, _configuration);
        _configuration.Validate();
        ValidateSourceSettings();
    }

    /// <summary>
    ///     Gets the batch size for reading.
    /// </summary>
    protected virtual int BatchSize => _configuration.BatchSize;

    /// <summary>
    ///     Gets the delivery semantic.
    /// </summary>
    protected virtual DeliverySemantic DeliverySemantic => _configuration.DeliverySemantic;

    /// <summary>
    ///     Gets the checkpoint strategy.
    /// </summary>
    protected virtual CheckpointStrategy CheckpointStrategy => _configuration.CheckpointStrategy;

    /// <summary>
    ///     Gets the identifier that a checkpoint is stored under, next to the node's id in the pipeline.
    /// </summary>
    /// <remarks>
    ///     <see cref="Type.FullName" /> would include the version of the assembly that declares <typeparamref name="T" />, so
    ///     every new version of an application would start reading from the beginning.
    /// </remarks>
    protected virtual string CheckpointId => $"{GetType()}_{_configuration.DatabaseName}.{_configuration.CollectionName}";

    /// <summary>
    ///     Gets the identifier that a checkpoint is stored under when the node runs outside a pipeline, so has no id.
    /// </summary>
    protected virtual string PipelineId => "default";

    /// <summary>
    ///     Gets the checkpoint storage backend.
    /// </summary>
    protected virtual ICheckpointStorage? CheckpointStorage => _configuration.CheckpointStorage;

    /// <summary>
    ///     Gets when the source saves its checkpoint.
    /// </summary>
    protected virtual CheckpointSaving CheckpointSaving => _configuration.CheckpointSaving;

    /// <summary>
    ///     Gets the checkpoint interval configuration.
    /// </summary>
    protected virtual CheckpointIntervalConfiguration CheckpointInterval => _configuration.CheckpointInterval;

    /// <summary>
    ///     Disposes resources used by the source node.
    /// </summary>
    public async ValueTask DisposeAsync()
    {
        if (_cursor != null)
            _cursor.Dispose();

        if (_ownedClient != null)
            _ownedClient.Dispose();

        GC.SuppressFinalize(this);
    }

    /// <summary>
    ///     Initializes the source node and returns a streaming data pipe.
    ///     Documents are streamed via a server-side cursor and never buffered fully in memory.
    /// </summary>
    /// <param name="context">The pipeline context.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A streaming data pipe backed by the MongoDB cursor.</returns>
    public override IDataStream<T> OpenStream(PipelineContext context, CancellationToken cancellationToken)
    {
        // The virtual members can differ from the configuration that the constructor validated.
        _configuration.ValidateCheckpointSettings(CheckpointStrategy, CheckpointStorage);
        MongoConfiguration.ValidateDeliverySemantic(DeliverySemantic, CheckpointStrategy);

        var stream = StreamDataAsync(context, cancellationToken);
        return new DataStream<T>(stream, $"{GetType().Name}");
    }

    private void ValidateSourceSettings()
    {
        _configuration.ValidateCheckpointSettings();
        MongoConfiguration.ValidateDeliverySemantic(_configuration.DeliverySemantic, _configuration.CheckpointStrategy);
    }

    private IMongoClient GetClient()
    {
        if (_client != null)
            return _client;

        if (!string.IsNullOrEmpty(_connectionString))
        {
            _ownedClient = new MongoClient(MongoConnectionFactory.CreateNodeSettings(_connectionString, _configuration));
            return _ownedClient;
        }

        if (_connectionProvider != null && _storageUri != null)
        {
            var connectionString = _connectionProvider.GetConnectionString(_storageUri);
            _ownedClient = new MongoClient(MongoConnectionFactory.CreateNodeSettings(connectionString, _configuration));
            return _ownedClient;
        }

        throw new InvalidOperationException("No MongoDB client or connection string provided.");
    }

    private static void ApplyStorageUriDefaults(StorageUri uri, MongoConfiguration configuration)
    {
        if (string.IsNullOrWhiteSpace(configuration.DatabaseName))
            configuration.DatabaseName = ExtractDatabaseName(uri.Path) ?? configuration.DatabaseName;

        if (string.IsNullOrWhiteSpace(configuration.CollectionName))
        {
            if (uri.Parameters.TryGetValue("collection", out var collection) && !string.IsNullOrWhiteSpace(collection))
                configuration.CollectionName = collection;
            else if (uri.Parameters.TryGetValue("table", out var table) && !string.IsNullOrWhiteSpace(table))
                configuration.CollectionName = table;
            else
                configuration.CollectionName = ExtractCollectionName(uri.Path) ?? configuration.CollectionName;
        }
    }

    private static string? ExtractDatabaseName(string? path)
    {
        if (string.IsNullOrWhiteSpace(path))
            return null;

        var segments = path
            .Split('/', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        return segments.Length > 0
            ? segments[0]
            : null;
    }

    private static string? ExtractCollectionName(string? path)
    {
        if (string.IsNullOrWhiteSpace(path))
            return null;

        var segments = path
            .Split('/', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        return segments.Length > 1
            ? segments[1]
            : null;
    }

    private MongoReadPosition CreateReadPosition()
    {
        string[] fields = CheckpointStrategy switch
        {
            CheckpointStrategy.Offset => [_configuration.CheckpointOffsetField!],
            CheckpointStrategy.KeyBased => _configuration.CheckpointKeyFields!,
            _ when _configuration.CheckpointKeyFields is { Length: > 0 } keys => keys,
            _ when !string.IsNullOrWhiteSpace(_configuration.CheckpointOffsetField) => [_configuration.CheckpointOffsetField],
            _ => [],
        };

        return new MongoReadPosition(fields, _configuration.CollectionName, _projection is not null);
    }

    private ICheckpointStorage ResolveCheckpointStorage(IMongoDatabase database)
    {
        if (CheckpointStorage is { } storage)
            return storage;

        if (CheckpointStrategy == CheckpointStrategy.InMemory)
            return _inMemoryCheckpoints ??= new InMemoryCheckpointStorage();

        return string.IsNullOrWhiteSpace(_configuration.CheckpointFilePath)
            ? new MongoCheckpointStorage(database, _configuration.CheckpointCollectionName)
            : new FileCheckpointStorage(_configuration.CheckpointFilePath);
    }

    private MongoSourceCheckpoint CreateCheckpoint(PipelineContext context, IMongoDatabase database, MongoReadPosition position)
    {
        // Checkpoints belong to a position in the graph, so the node's id is the key when it has one.
        var pipelineId = context.NodeEnvironment.TryGetNodeId(this, out var nodeId) ? nodeId : PipelineId;
        var checkpoint = new SourceCheckpoint(context, ResolveCheckpointStorage(database), pipelineId, CheckpointId, CheckpointSaving, CheckpointInterval);

        return new MongoSourceCheckpoint(checkpoint, position, DeliverySemantic, CheckpointInterval.RowCountInterval);
    }

    private async IAsyncEnumerable<T> StreamDataAsync(PipelineContext context, [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var client = GetClient();
        var database = client.GetDatabase(_configuration.DatabaseName);
        var collection = database.GetCollection<BsonDocument>(_configuration.CollectionName);

        if (_configuration.ReadPreference.HasValue)
            collection = collection.WithReadPreference(MongoConnectionFactory.ToReadPreference(_configuration.ReadPreference.Value));

        var filter = _filter ?? Builders<BsonDocument>.Filter.Empty;

        var options = new FindOptions<BsonDocument>
        {
            BatchSize = BatchSize,
            NoCursorTimeout = _configuration.NoCursorTimeout,
        };

        if (_projection != null)
            options.Projection = _projection;

        if (_sort != null)
            options.Sort = _sort;

        MongoSourceCheckpoint? checkpoint = null;

        if (CheckpointStrategy != CheckpointStrategy.None)
        {
            var position = CreateReadPosition();

            if (_sort != null)
                position.EnsureCompatible(_sort.Render(new RenderArgs<BsonDocument>(collection.DocumentSerializer, collection.Settings.SerializerRegistry)));

            checkpoint = CreateCheckpoint(context, database, position);
            filter = await checkpoint.ResumeAsync(filter, cancellationToken).ConfigureAwait(false);
            options.Sort = position.Sort;
        }

        using var cursor = _cursor = await collection.FindAsync(filter, options, cancellationToken).ConfigureAwait(false);

        var mapper = _customMapper ?? MongoMapperBuilder.GetOrCreateMapper<T>();

        while (await cursor.MoveNextAsync(cancellationToken).ConfigureAwait(false))
        {
            var batch = cursor.Current as IReadOnlyList<BsonDocument> ?? [.. cursor.Current];

            for (var index = 0; index < batch.Count; index++)
            {
                var position = checkpoint is null ? null : await checkpoint.BeforeAsync(batch, index, cancellationToken).ConfigureAwait(false);

                if (Map(batch[index], mapper) is { } item)
                    yield return item;

                if (checkpoint is not null)
                    await checkpoint.AfterAsync(position, cancellationToken).ConfigureAwait(false);
            }
        }

        if (checkpoint is not null)
            await checkpoint.CompleteAsync(cancellationToken).ConfigureAwait(false);
    }

    private T? Map(BsonDocument document, Func<MongoRow, T> mapper)
    {
        try
        {
            return mapper(new MongoRow(document));
        }
        catch (Exception ex) when (ex is not MongoMappingException)
        {
            if (_configuration.ThrowOnMappingError)
                throw new MongoMappingException($"Failed to map document to {typeof(T).Name}", null, document, ex);

            _ = _configuration.DocumentErrorHandler?.Invoke(ex, document);
            return null;
        }
    }
}
