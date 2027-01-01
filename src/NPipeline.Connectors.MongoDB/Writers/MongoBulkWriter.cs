using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Mapping;
using OurMongoWriteException = NPipeline.Connectors.MongoDB.Exceptions.MongoWriteException;

namespace NPipeline.Connectors.MongoDB.Writers;

/// <summary>
///     Maximally flexible writer that supports custom write models.
///     Default behavior uses InsertOneModel with IsOrdered = false.
///     Can produce any mix of InsertOneModel, ReplaceOneModel, UpdateOneModel, DeleteOneModel.
/// </summary>
/// <typeparam name="T">The type of objects to write.</typeparam>
public class MongoBulkWriter<T> : IMongoWriter<T>, IPreparedMongoWriter<T>
{
    private readonly Func<T, BsonDocument>? _documentMapper;
    private readonly Func<T, WriteModel<BsonDocument>>? _writeModelBuilder;

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoBulkWriter{T}" /> class with default insert behavior.
    /// </summary>
    /// <param name="documentMapper">Optional custom document mapper function.</param>
    public MongoBulkWriter(Func<T, BsonDocument>? documentMapper = null)
    {
        _documentMapper = documentMapper;
        _writeModelBuilder = null;
    }

    /// <summary>
    ///     Initializes a new instance of the <see cref="MongoBulkWriter{T}" /> class with custom write model builder.
    /// </summary>
    /// <param name="writeModelBuilder">
    ///     Custom function to build write models for each item.
    ///     This allows mixing InsertOneModel, ReplaceOneModel, UpdateOneModel, and DeleteOneModel.
    ///     The models are sent as built, so <see cref="OnDuplicateAction.Overwrite" /> doesn't apply to them.
    /// </param>
    /// <param name="documentMapper">Optional custom document mapper function.</param>
    public MongoBulkWriter(
        Func<T, WriteModel<BsonDocument>> writeModelBuilder,
        Func<T, BsonDocument>? documentMapper = null)
    {
        _writeModelBuilder = writeModelBuilder ?? throw new ArgumentNullException(nameof(writeModelBuilder));
        _documentMapper = documentMapper;
    }

    /// <summary>
    ///     Gets what an item replaces with <see cref="OnDuplicateAction.Overwrite" />. Null matches on
    ///     <see cref="MongoConfiguration.UpsertKeyFields" />.
    /// </summary>
    internal Func<T, FilterDefinition<BsonDocument>>? OverwriteFilterBuilder { get; init; }

    /// <summary>
    ///     Writes a batch of documents to MongoDB using BulkWrite.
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
        var writeModels = new List<WriteModel<BsonDocument>>(itemList.Count);

        foreach (var item in itemList)
        {
            try
            {
                WriteModel<BsonDocument> writeModel;

                if (_writeModelBuilder != null)
                {
                    // Use custom write model builder
                    writeModel = _writeModelBuilder(item);
                }
                else
                {
                    writeModel = MongoWriteModels.ForInsert(item, mapper(item), configuration, OverwriteFilterBuilder);
                }

                writeModels.Add(writeModel);
            }
            catch (Exception ex)
            {
                if (configuration.ContinueOnError)
                {
                    configuration.DocumentErrorHandler?.Invoke(ex, null);
                    continue;
                }

                throw new OurMongoWriteException(
                    $"Failed to prepare bulk write model: {ex.Message}",
                    configuration.CollectionName,
                    itemList.Count,
                    ex);
            }
        }

        return writeModels;
    }

    private static Task SendAsync(
        IMongoCollection<BsonDocument> collection,
        IReadOnlyList<WriteModel<BsonDocument>> writeModels,
        MongoConfiguration configuration,
        CancellationToken cancellationToken) =>
        MongoBatchSender.SendAsync(
            writeModels,
            configuration,
            async batch => MongoBatchSender.CountWritten(await collection.BulkWriteAsync(
                batch, new BulkWriteOptions { IsOrdered = configuration.OrderedWrites }, cancellationToken).ConfigureAwait(false)),
            (exception, writtenCount) => new OurMongoWriteException(
                $"Bulk write error to {configuration.CollectionName}: {exception.Message}",
                configuration.CollectionName,
                writeModels.Count,
                exception)
            {
                SuccessfullyWrittenCount = writtenCount,
                WriteErrorCode = MongoBatchSender.FirstReportedError(exception, configuration)?.Code,
            });
}
