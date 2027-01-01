using MongoDB.Bson;
using MongoDB.Bson.IO;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Exceptions;

namespace NPipeline.Connectors.MongoDB.Checkpointing;

/// <summary>
///     Orders a read by the checkpoint fields and turns a document into a position that a later read can start after.
/// </summary>
/// <remarks>
///     <c>_id</c> always ends the order, because without a unique last field the documents that share the last
///     position's values would be skipped.
/// </remarks>
internal sealed class MongoReadPosition
{
    private const string IdField = "_id";

    private static readonly JsonWriterSettings CanonicalJson = new() { OutputMode = JsonOutputMode.CanonicalExtendedJson };

    private readonly string _collectionName;
    private readonly string[] _fields;
    private readonly bool _projected;

    public MongoReadPosition(IEnumerable<string> fields, string collectionName, bool projected)
    {
        // A field after _id can't affect the order.
        _fields = [.. fields.TakeWhile(field => field != IdField).Distinct(), IdField];
        _collectionName = collectionName;
        _projected = projected;
    }

    public BsonDocument Sort => new(_fields.Select(name => new BsonElement(name, 1)));

    /// <summary>
    ///     Fails when the caller's sort would return documents in another order than the one positions are compared in.
    /// </summary>
    public void EnsureCompatible(BsonDocument sort)
    {
        var required = Sort;

        var compatible = sort.ElementCount <= required.ElementCount
                         && sort.Zip(required).All(pair =>
                             pair.First.Name == pair.Second.Name && pair.First.Value.IsNumeric && pair.First.Value.ToDouble() == 1);

        if (!compatible)
        {
            throw new InvalidOperationException(
                $"The sort {sort.ToJson()} conflicts with the checkpoint, which needs documents in the order {required.ToJson()}. " +
                "Remove the sort, or change the checkpoint fields to match it.");
        }
    }

    /// <summary>
    ///     Reads the position of a document as canonical extended JSON, which keeps the BSON type of each value.
    /// </summary>
    public string Of(BsonDocument document) =>
        new BsonDocument(_fields.Select(field => new BsonElement(field, ValueOf(document, field)))).ToJson(CanonicalJson);

    /// <summary>
    ///     Builds the filter that matches the documents after a stored position.
    /// </summary>
    public FilterDefinition<BsonDocument> After(string position)
    {
        var values = Parse(position);

        // $expr compares across BSON types in the same total order that sort uses. A plain { field: { $gt: value } }
        // matches only values of the same type, so it would silently lose the others.
        var after = new BsonDocument("$expr", new BsonDocument("$gt", new BsonArray
        {
            new BsonArray(_fields.Select(field => $"${field}")),
            Literal(new BsonArray(values)),
        }));

        // The array comparison can't use an index. This condition is implied by it, and can. A missing field sorts as
        // null, but $expr puts it before null, so the condition would be wrong for a position at null or lower.
        if (values[0].BsonType is BsonType.Null or BsonType.Undefined or BsonType.MinKey)
            return after;

        var fromFirstField = new BsonDocument("$expr", new BsonDocument("$gte", new BsonArray { $"${_fields[0]}", Literal(values[0]) }));
        return new BsonDocument("$and", new BsonArray { fromFirstField, after });

        static BsonDocument Literal(BsonValue value) => new("$literal", value);
    }

    private BsonValue[] Parse(string position)
    {
        if (!BsonDocument.TryParse(position, out var stored))
        {
            throw new MongoConnectorException(
                $"The stored checkpoint '{position}' isn't a MongoDB source checkpoint. Delete it to read from the start.",
                _collectionName, "Read");
        }

        if (!stored.Names.SequenceEqual(_fields))
        {
            throw new MongoConnectorException(
                $"The stored checkpoint is for the fields ({string.Join(", ", stored.Names)}), but the source is configured for " +
                $"({string.Join(", ", _fields)}). Restore the checkpoint fields, or delete the checkpoint to read from the start.",
                _collectionName, "Read");
        }

        return [.. stored.Values];
    }

    private BsonValue ValueOf(BsonDocument document, string field)
    {
        BsonValue? value = document;

        foreach (var name in field.Split('.'))
        {
            value = value is BsonDocument parent && parent.TryGetValue(name, out var child) ? child : null;

            if (value is BsonArray)
            {
                throw new MongoConnectorException(
                    $"The checkpoint field '{field}' holds an array in the document with _id {document.GetValue(IdField, BsonNull.Value)}. " +
                    "A checkpoint field needs a single value.",
                    _collectionName, "Read");
            }
        }

        // A sort treats a missing field as null, but here it can also mean that the real value was projected away. Every
        // stored document has an _id, so a missing one always means that.
        if (value is null && (_projected || field == IdField))
        {
            throw new MongoConnectorException(
                $"A document has no '{field}' field, which the checkpoint needs. Keep the field in the source's projection or view.",
                _collectionName, "Read");
        }

        return value ?? BsonNull.Value;
    }
}
