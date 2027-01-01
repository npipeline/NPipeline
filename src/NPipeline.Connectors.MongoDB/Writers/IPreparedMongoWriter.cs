using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;

namespace NPipeline.Connectors.MongoDB.Writers;

/// <summary>
///     A writer that separates mapping a batch from sending it, so the sink can map once and retry only the send. A
///     retry then re-sends the same documents, with the same <c>_id</c> values, instead of freshly mapped ones.
/// </summary>
/// <typeparam name="T">The type of objects to write.</typeparam>
internal interface IPreparedMongoWriter<in T>
{
    /// <summary>Maps the items to the write models to send. Mapping failures surface here, before any write.</summary>
    IReadOnlyList<WriteModel<BsonDocument>> Prepare(IEnumerable<T> items, MongoConfiguration configuration);

    /// <summary>Sends prepared write models. Safe to call again with the same models after a failure.</summary>
    Task SendAsync(
        IMongoCollection<BsonDocument> collection,
        IReadOnlyList<WriteModel<BsonDocument>> models,
        MongoConfiguration configuration,
        CancellationToken cancellationToken);
}

internal static class MongoWriteModels
{
    /// <summary>
    ///     Gives a document to be inserted an <c>_id</c> if it has none, so every attempt to insert it carries the same
    ///     one. Without it the driver generates a new <c>_id</c> for each freshly mapped copy, and a retry after a
    ///     partly applied insert writes the applied documents a second time.
    /// </summary>
    public static BsonDocument WithId(BsonDocument document)
    {
        if (!document.Contains("_id"))
            document.InsertAt(0, new BsonElement("_id", ObjectId.GenerateNewId()));

        return document;
    }

    /// <summary>
    ///     Builds the model that writes a new document: an insert or, with <see cref="OnDuplicateAction.Overwrite" />, a
    ///     replace that inserts when nothing matches.
    /// </summary>
    /// <param name="item">The item being written.</param>
    /// <param name="document">The document the item was mapped to.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="overwriteFilterBuilder">Builds what to replace when overwriting. Null matches on the key fields.</param>
    public static WriteModel<BsonDocument> ForInsert<T>(
        T item,
        BsonDocument document,
        MongoConfiguration configuration,
        Func<T, FilterDefinition<BsonDocument>>? overwriteFilterBuilder) =>
        configuration.OnDuplicate == OnDuplicateAction.Overwrite
            ? ForUpsert(document, overwriteFilterBuilder?.Invoke(item) ?? KeyFilter(document, configuration.UpsertKeyFields))
            : new InsertOneModel<BsonDocument>(WithId(document));

    /// <summary>Builds the model that replaces the document the filter matches, or inserts the document if none does.</summary>
    public static WriteModel<BsonDocument> ForUpsert(BsonDocument document, FilterDefinition<BsonDocument> filter) =>
        new ReplaceOneModel<BsonDocument>(filter, document) { IsUpsert = true };

    /// <summary>
    ///     Builds the filter that finds the stored version of a document by its key fields. Every key field must be
    ///     present, and at least one must have a value: matching on less would replace an unrelated document.
    /// </summary>
    /// <exception cref="InvalidOperationException">The document has no usable key, or there are no key fields.</exception>
    public static FilterDefinition<BsonDocument> KeyFilter(BsonDocument document, string[] keyFields)
    {
        if (keyFields.Length == 0)
            throw new InvalidOperationException("UpsertKeyFields is empty, so there is nothing to match the document on.");

        var filters = new List<FilterDefinition<BsonDocument>>(keyFields.Length);
        var hasValue = false;

        foreach (var keyField in keyFields)
        {
            if (!document.TryGetValue(keyField, out var value))
            {
                throw new InvalidOperationException(
                    $"The document has no top-level field '{keyField}', which UpsertKeyFields lists. UpsertKeyFields takes " +
                    $"document field names, which are case-sensitive, not .NET property names. " +
                    $"The document's fields are: {string.Join(", ", document.Names)}.");
            }

            hasValue |= !value.IsBsonNull;
            filters.Add(Builders<BsonDocument>.Filter.Eq(keyField, value));
        }

        // Equality with null also matches documents that don't have the field at all.
        if (!hasValue)
        {
            throw new InvalidOperationException(
                $"The document's UpsertKeyFields ({string.Join(", ", keyFields)}) are all null, so they don't identify a document.");
        }

        return Builders<BsonDocument>.Filter.And(filters);
    }
}
