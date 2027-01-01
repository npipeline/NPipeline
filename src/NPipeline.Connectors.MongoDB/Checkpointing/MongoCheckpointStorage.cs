using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;

namespace NPipeline.Connectors.MongoDB.Checkpointing;

/// <summary>
///     Keeps checkpoints in a MongoDB collection, one document per pipeline and node.
/// </summary>
/// <remarks>
///     Checkpoints are written with majority write concern and read from the primary, whatever the client's defaults, so
///     a failover or a lagging secondary doesn't bring back an older checkpoint.
/// </remarks>
public sealed class MongoCheckpointStorage : ICheckpointStorage
{
    /// <summary>
    ///     The collection that holds checkpoints when none is named.
    /// </summary>
    public const string DefaultCollectionName = "pipeline_checkpoints";

    private readonly IMongoCollection<BsonDocument> _collection;

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoCheckpointStorage" /> class.
    /// </summary>
    /// <param name="database">The database that holds the checkpoint collection.</param>
    /// <param name="collectionName">The checkpoint collection. MongoDB creates it on the first save.</param>
    public MongoCheckpointStorage(IMongoDatabase database, string collectionName = DefaultCollectionName)
    {
        ArgumentNullException.ThrowIfNull(database);
        ArgumentException.ThrowIfNullOrWhiteSpace(collectionName);

        _collection = database.GetCollection<BsonDocument>(collectionName)
            .WithReadPreference(ReadPreference.Primary)
            .WithWriteConcern(WriteConcern.WMajority);
    }

    /// <inheritdoc />
    public async Task<Checkpoint?> LoadAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default)
    {
        var document = await _collection.Find(ById(pipelineId, nodeId)).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);

        if (document is null)
            return null;

        var metadata = document.TryGetValue("metadata", out var stored) && stored is BsonDocument entries
            ? entries.ToDictionary(entry => entry.Name, entry => entry.Value.AsString)
            : null;

        return new Checkpoint(document["value"].AsString, new DateTimeOffset(document["timestamp"].ToUniversalTime()), metadata);
    }

    /// <inheritdoc />
    public Task SaveAsync(string pipelineId, string nodeId, Checkpoint checkpoint, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(checkpoint);

        var document = new BsonDocument
        {
            { "_id", Id(pipelineId, nodeId) },
            { "value", checkpoint.Value },
            { "timestamp", checkpoint.Timestamp.UtcDateTime },
        };

        if (checkpoint.Metadata is not null)
            document.Add("metadata", new BsonDocument(checkpoint.Metadata.Select(entry => new BsonElement(entry.Key, entry.Value))));

        return _collection.ReplaceOneAsync(ById(pipelineId, nodeId), document, new ReplaceOptions { IsUpsert = true }, cancellationToken);
    }

    /// <inheritdoc />
    public Task DeleteAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) =>
        _collection.DeleteOneAsync(ById(pipelineId, nodeId), cancellationToken);

    /// <inheritdoc />
    public Task<bool> ExistsAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) =>
        _collection.Find(ById(pipelineId, nodeId)).AnyAsync(cancellationToken);

    private static FilterDefinition<BsonDocument> ById(string pipelineId, string nodeId) =>
        Builders<BsonDocument>.Filter.Eq("_id", Id(pipelineId, nodeId));

    private static BsonDocument Id(string pipelineId, string nodeId) =>
        new() { { "pipelineId", pipelineId }, { "nodeId", nodeId } };
}
