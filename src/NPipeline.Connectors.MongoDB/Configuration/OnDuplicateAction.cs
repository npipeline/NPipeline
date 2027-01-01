namespace NPipeline.Connectors.MongoDB.Configuration;

/// <summary>
///     Defines the action to take when a duplicate key is encountered by the InsertMany and BulkWrite strategies.
/// </summary>
public enum OnDuplicateAction
{
    /// <summary>
    ///     Keeps the existing document, skips the duplicate, and continues with the next document. Any other write error
    ///     still fails the batch.
    /// </summary>
    /// <remarks>
    ///     An ordered write stops at each duplicate, so with <see cref="MongoConfiguration.OrderedWrites" /> every
    ///     duplicate costs an extra round trip to the server.
    /// </remarks>
    Ignore,

    /// <summary>
    ///     Replaces the existing document with the new one. The existing document is the one with the same
    ///     <see cref="MongoConfiguration.UpsertKeyFields" />; a conflict on any other unique index still fails the batch.
    /// </summary>
    Overwrite,

    /// <summary>
    ///     Fails the entire batch operation when a duplicate is encountered.
    /// </summary>
    Fail,
}
