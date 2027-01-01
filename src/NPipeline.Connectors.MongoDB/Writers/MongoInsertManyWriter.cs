using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Mapping;
using OurMongoWriteException = NPipeline.Connectors.MongoDB.Exceptions.MongoWriteException;

namespace NPipeline.Connectors.MongoDB.Writers;

/// <summary>
///     Writer that uses InsertMany for batch inserts.
///     Fastest for new documents. <see cref="MongoConfiguration.OnDuplicate" /> decides what happens to duplicates; with
///     <see cref="OnDuplicateAction.Overwrite" /> it sends replacements through BulkWrite instead.
/// </summary>
/// <typeparam name="T">The type of objects to write.</typeparam>
public class MongoInsertManyWriter<T> : IMongoWriter<T>, IPreparedMongoWriter<T>
{
    private readonly Func<T, BsonDocument>? _documentMapper;

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoInsertManyWriter{T}" /> class.
    /// </summary>
    /// <param name="documentMapper">Optional custom document mapper function.</param>
    public MongoInsertManyWriter(Func<T, BsonDocument>? documentMapper = null)
    {
        _documentMapper = documentMapper;
    }

    /// <summary>
    ///     Gets what an item replaces with <see cref="OnDuplicateAction.Overwrite" />. Null matches on
    ///     <see cref="MongoConfiguration.UpsertKeyFields" />.
    /// </summary>
    internal Func<T, FilterDefinition<BsonDocument>>? OverwriteFilterBuilder { get; init; }

    /// <summary>
    ///     Writes a batch of documents to MongoDB using InsertMany.
    /// </summary>
    /// <param name="collection">The MongoDB collection to write to.</param>
    /// <param name="items">The items to write.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    public async Task WriteBatchAsync(
        IMongoCollection<BsonDocument> collection,
        IEnumerable<T> items,
        MongoConfiguration configuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(collection);
        ArgumentNullException.ThrowIfNull(configuration);

        var models = Prepare(items, configuration);

        if (models.Count > 0)
            await SendAsync(collection, models, configuration, cancellationToken).ConfigureAwait(false);
    }

    IReadOnlyList<WriteModel<BsonDocument>> IPreparedMongoWriter<T>.Prepare(IEnumerable<T> items, MongoConfiguration configuration) =>
        Prepare(items, configuration);

    Task IPreparedMongoWriter<T>.SendAsync(
        IMongoCollection<BsonDocument> collection,
        IReadOnlyList<WriteModel<BsonDocument>> models,
        MongoConfiguration configuration,
        CancellationToken cancellationToken) =>
        SendAsync(collection, models, configuration, cancellationToken);

    private List<WriteModel<BsonDocument>> Prepare(IEnumerable<T> items, MongoConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(configuration);

        var itemList = items.ToList();
        var mapper = _documentMapper ?? MongoWriteDocumentMapper.GetOrCreateMapper<T>();
        var models = new List<WriteModel<BsonDocument>>(itemList.Count);

        foreach (var item in itemList)
        {
            try
            {
                models.Add(MongoWriteModels.ForInsert(item, mapper(item), configuration, OverwriteFilterBuilder));
            }
            catch (Exception ex)
            {
                if (configuration.ContinueOnError)
                {
                    configuration.DocumentErrorHandler?.Invoke(ex, null);
                    continue;
                }

                throw new OurMongoWriteException(
                    $"Failed to map document for insert: {ex.Message}",
                    configuration.CollectionName,
                    itemList.Count,
                    ex);
            }
        }

        return models;
    }

    private static Task SendAsync(
        IMongoCollection<BsonDocument> collection,
        IReadOnlyList<WriteModel<BsonDocument>> models,
        MongoConfiguration configuration,
        CancellationToken cancellationToken) =>
        MongoBatchSender.SendAsync(
            models,
            configuration,
            batch => InsertAsync(collection, batch, configuration, cancellationToken),
            (exception, writtenCount) => CreateException(exception, configuration, models.Count, writtenCount));

    private static async Task<long> InsertAsync(
        IMongoCollection<BsonDocument> collection,
        IReadOnlyList<WriteModel<BsonDocument>> models,
        MongoConfiguration configuration,
        CancellationToken cancellationToken)
    {
        // Overwriting needs replace models, which only a bulk write can send.
        if (configuration.OnDuplicate == OnDuplicateAction.Overwrite)
        {
            return MongoBatchSender.CountWritten(await collection.BulkWriteAsync(
                models, new BulkWriteOptions { IsOrdered = configuration.OrderedWrites }, cancellationToken).ConfigureAwait(false));
        }

        var documents = models.Select(static m => ((InsertOneModel<BsonDocument>)m).Document).ToList();

        await collection.InsertManyAsync(
            documents, new InsertManyOptions { IsOrdered = configuration.OrderedWrites }, cancellationToken).ConfigureAwait(false);

        return documents.Count;
    }

    private static OurMongoWriteException CreateException(
        MongoBulkWriteException<BsonDocument> exception,
        MongoConfiguration configuration,
        int batchCount,
        int writtenCount)
    {
        var error = MongoBatchSender.FirstReportedError(exception, configuration);

        var message = error?.Category == ServerErrorCategory.DuplicateKey
            ? $"Duplicate key error during insert to {configuration.CollectionName}"
            : $"Bulk write error during insert to {configuration.CollectionName}: {exception.Message}";

        return new OurMongoWriteException(message, configuration.CollectionName, batchCount, exception)
        {
            SuccessfullyWrittenCount = writtenCount,
            WriteErrorCode = error?.Code,
        };
    }
}
