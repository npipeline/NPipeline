using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.Configuration;

namespace NPipeline.Connectors.MongoDB.Checkpointing;

/// <summary>
///     Resumes one read of a collection from its stored checkpoint, and moves the checkpoint as documents are handed on.
/// </summary>
/// <remarks>
///     A <see cref="CheckpointManager" /> saves its current checkpoint when it's disposed, including after a failure. That
///     would move the checkpoint past documents that the failed pipeline still held, so the manager is never disposed
///     here, and <see cref="CompleteAsync" /> saves once the whole collection is read.
/// </remarks>
internal sealed class MongoSourceCheckpoint(CheckpointManager manager, MongoReadPosition position, DeliverySemantic semantic, int rowInterval)
{
    public async Task<FilterDefinition<BsonDocument>> ResumeAsync(FilterDefinition<BsonDocument> filter, CancellationToken cancellationToken)
    {
        var stored = await manager.LoadAsync(cancellationToken).ConfigureAwait(false);

        return stored is null
            ? filter
            : Builders<BsonDocument>.Filter.And(filter, position.After(stored.Value));
    }

    /// <summary>
    ///     Called before a document is handed on, or skipped. At most once saves the position of a whole group here, before
    ///     any of it is handed on. At least once returns the document's position for <see cref="AfterAsync" />: it's read
    ///     now because a mapper can change the document.
    /// </summary>
    public async ValueTask<string?> BeforeAsync(IReadOnlyList<BsonDocument> batch, int index, CancellationToken cancellationToken)
    {
        if (semantic != DeliverySemantic.AtMostOnce)
            return position.Of(batch[index]);

        var groupSize = rowInterval > 0 ? rowInterval : batch.Count;

        if (index % groupSize == 0)
        {
            var last = batch[Math.Min(index + groupSize, batch.Count) - 1];
            await manager.UpdateAsync(position.Of(last), forceSave: true, cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        return null;
    }

    /// <summary>
    ///     Called when the pipeline asks for the next document, or when a document was skipped.
    /// </summary>
    public Task AfterAsync(string? handedOn, CancellationToken cancellationToken) =>
        handedOn is null
            ? Task.CompletedTask
            : manager.UpdateAsync(handedOn, cancellationToken: cancellationToken);

    public Task CompleteAsync(CancellationToken cancellationToken) => manager.SaveAsync(cancellationToken);
}
