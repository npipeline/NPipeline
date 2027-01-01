using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;

namespace NPipeline.Connectors.MongoDB.Writers;

/// <summary>
///     Sends a batch of inserts, applying <see cref="OnDuplicateAction.Ignore" />.
/// </summary>
internal static class MongoBatchSender
{
    private const int ResumeSize = 32;

    /// <summary>
    ///     Sends the models. With <see cref="OnDuplicateAction.Ignore" />, duplicates are skipped and every other model is
    ///     still sent; any other write error fails the batch.
    /// </summary>
    /// <param name="models">The models to send.</param>
    /// <param name="configuration">The MongoDB configuration.</param>
    /// <param name="send">Sends some of the models, and returns how many documents that wrote.</param>
    /// <param name="createException">Creates the exception for a failed batch, given how many documents were written.</param>
    public static async Task SendAsync(
        IReadOnlyList<WriteModel<BsonDocument>> models,
        MongoConfiguration configuration,
        Func<IReadOnlyList<WriteModel<BsonDocument>>, Task<long>> send,
        Func<MongoBulkWriteException<BsonDocument>, int, Exception> createException)
    {
        var next = 0;
        var size = models.Count;
        long writtenCount = 0;

        while (next < models.Count)
        {
            var batch = size >= models.Count && next == 0
                ? models
                : models.Skip(next).Take(size).ToList();

            try
            {
                writtenCount += await send(batch).ConfigureAwait(false);
                next += batch.Count;
                size *= 2;
            }
            catch (MongoBulkWriteException<BsonDocument> ex)
            {
                writtenCount += CountWritten(ex.Result);

                var onlyIgnoredDuplicates = ex.WriteErrors.Count > 0 &&
                                            ex.WriteConcernError == null &&
                                            FirstReportedError(ex, configuration) == null;

                if (!onlyIgnoredDuplicates)
                    throw createException(ex, (int)writtenCount);

                // An unordered write has already tried every model.
                if (!configuration.OrderedWrites)
                    return;

                // An ordered write stopped at the duplicate, so carry on with the models after it. Duplicates tend to
                // come together (a load that is run again), and each one stops the write again, so resume with a small
                // batch that grows while there are none, instead of sending the whole remainder for every duplicate.
                next += ex.WriteErrors[^1].Index + 1;
                size = ResumeSize;
            }
        }
    }

    /// <summary>Gets the first write error that fails the batch, which an ignored duplicate does not.</summary>
    public static BulkWriteError? FirstReportedError(MongoBulkWriteException<BsonDocument> exception, MongoConfiguration configuration) =>
        exception.WriteErrors.FirstOrDefault(e =>
            e.Category != ServerErrorCategory.DuplicateKey || configuration.OnDuplicate != OnDuplicateAction.Ignore);

    /// <summary>Gets how many documents a bulk write wrote, or 0 if the server didn't acknowledge it.</summary>
    public static long CountWritten(BulkWriteResult<BsonDocument>? result) =>
        result is not { IsAcknowledged: true }
            ? 0
            : result.InsertedCount + result.ModifiedCount + result.Upserts.Count + result.DeletedCount;
}
