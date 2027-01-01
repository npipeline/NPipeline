namespace NPipeline.Connectors.Configuration;

/// <summary>
///     When a source saves its checkpoint.
/// </summary>
public enum CheckpointSaving
{
    /// <summary>
    ///     Once, when the source was read to its end and the run has succeeded, so that every sink has written what it was
    ///     given. After a run that fails or is cancelled, the next run reads the same items again, and never misses one.
    /// </summary>
    WhenRunSucceeds,

    /// <summary>
    ///     At every <see cref="Checkpointing.CheckpointIntervalConfiguration">interval</see> as items are handed on, and when
    ///     the run succeeds. After a long read fails, the next run resumes near where it stopped.
    /// </summary>
    /// <remarks>
    ///     A saved checkpoint can be past items that a batching, buffering or parallel node still holds. If the run then fails,
    ///     no later run reads those items. Use it only when every node finishes an item before it asks for the next one, or
    ///     when missing some items is acceptable.
    /// </remarks>
    WhileReading,
}
