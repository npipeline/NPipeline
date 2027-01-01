using System.Diagnostics;
using NPipeline.Connectors.Configuration;
using NPipeline.Pipeline;

namespace NPipeline.Connectors.Checkpointing;

/// <summary>
///     The checkpoint of one read of a source: where the read starts, and when its new position is safe to save.
/// </summary>
/// <remarks>
///     <para>
///         A source runs ahead of the sinks, which can still hold items that it handed on. If its position were saved then
///         and the run failed, no later run would read those items. So the position stays in memory while the source is read,
///         and is saved once the run has succeeded, unless <see cref="CheckpointSaving.WhileReading" /> says otherwise.
///     </para>
///     <para>
///         Create one each time the source's stream is opened, and call <see cref="LoadAsync" /> before the first item,
///         <see cref="AdvanceAsync" /> after each item, and <see cref="CompleteAsync" /> after the last one. Outside a
///         pipeline run, such as in a unit test, nothing reports success, so completing the read saves the position.
///     </para>
/// </remarks>
public sealed class SourceCheckpoint
{
    private readonly bool _inRun;
    private readonly CheckpointIntervalConfiguration _interval;
    private readonly string _nodeId;
    private readonly string _pipelineId;
    private readonly CheckpointSaving _saving;
    private readonly ICheckpointStorage _storage;
    private bool _completed;
    private long _lastSave = Stopwatch.GetTimestamp();
    private string? _position;
    private int _unsaved;

    /// <summary>
    ///     Initializes a new instance of the <see cref="SourceCheckpoint" /> class.
    /// </summary>
    /// <param name="context">The context of the run that reads the source.</param>
    /// <param name="storage">Where the checkpoint is kept.</param>
    /// <param name="pipelineId">The first part of the checkpoint's key.</param>
    /// <param name="nodeId">The second part of the checkpoint's key.</param>
    /// <param name="saving">When the checkpoint is saved.</param>
    /// <param name="interval">How often <see cref="CheckpointSaving.WhileReading" /> saves.</param>
    public SourceCheckpoint(
        PipelineContext context,
        ICheckpointStorage storage,
        string pipelineId,
        string nodeId,
        CheckpointSaving saving = CheckpointSaving.WhenRunSucceeds,
        CheckpointIntervalConfiguration? interval = null)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(storage);

        _storage = storage;
        _pipelineId = pipelineId;
        _nodeId = nodeId;
        _saving = saving;
        _interval = interval ?? new CheckpointIntervalConfiguration();
        _inRun = context.TryRegisterForRunSuccess(OnRunSucceededAsync);
    }

    /// <summary>
    ///     A node id that earlier versions stored the checkpoint under. If there is no checkpoint under the current id,
    ///     <see cref="LoadAsync" /> moves the earlier one there.
    /// </summary>
    public string? PreviousNodeId { get; init; }

    /// <summary>
    ///     Loads the checkpoint to resume after, or <c>null</c> to read from the start.
    /// </summary>
    public async Task<Checkpoint?> LoadAsync(CancellationToken cancellationToken = default)
    {
        var checkpoint = await _storage.LoadAsync(_pipelineId, _nodeId, cancellationToken).ConfigureAwait(false);

        if (checkpoint is not null || PreviousNodeId is null)
            return checkpoint;

        checkpoint = await _storage.LoadAsync(_pipelineId, PreviousNodeId, cancellationToken).ConfigureAwait(false);

        if (checkpoint is not null)
        {
            // Moved, not copied: if the earlier one stayed, deleting the checkpoint to start again would bring it back.
            await _storage.SaveAsync(_pipelineId, _nodeId, checkpoint, cancellationToken).ConfigureAwait(false);
            await _storage.DeleteAsync(_pipelineId, PreviousNodeId, cancellationToken).ConfigureAwait(false);
        }

        return checkpoint;
    }

    /// <summary>
    ///     Records that the source has handed on, or skipped, the item at <paramref name="position" />. Call it when the next
    ///     item is asked for.
    /// </summary>
    /// <param name="position">The checkpoint value that resumes after the item.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    public Task AdvanceAsync(string position, CancellationToken cancellationToken = default)
    {
        _position = position;
        _unsaved++;

        return _saving == CheckpointSaving.WhileReading && IsSaveDue()
            ? SaveNowAsync(position, cancellationToken)
            : Task.CompletedTask;
    }

    /// <summary>
    ///     Records that the source was read to its end.
    /// </summary>
    public Task CompleteAsync(CancellationToken cancellationToken = default)
    {
        _completed = true;
        return _inRun ? Task.CompletedTask : SavePositionAsync(cancellationToken);
    }

    /// <summary>
    ///     Saves <paramref name="position" /> at once, whatever becomes of the run. Called before the items up to that position
    ///     are handed on, it makes delivery at most once.
    /// </summary>
    /// <param name="position">The checkpoint value to save.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    public async Task SaveNowAsync(string position, CancellationToken cancellationToken = default)
    {
        await _storage.SaveAsync(_pipelineId, _nodeId, Checkpoint.Create(position), cancellationToken).ConfigureAwait(false);
        _unsaved = 0;
        _lastSave = Stopwatch.GetTimestamp();
    }

    private bool IsSaveDue() =>
        (_interval.RowCountInterval > 0 && _unsaved >= _interval.RowCountInterval) ||
        (_interval.TimeInterval > TimeSpan.Zero && Stopwatch.GetElapsedTime(_lastSave) >= _interval.TimeInterval);

    private async ValueTask OnRunSucceededAsync(CancellationToken cancellationToken)
    {
        // A run can succeed without reading the whole source, when a node stops early or is given up on. The items it still
        // held then can't be told from the ones it finished.
        if (_completed || _saving == CheckpointSaving.WhileReading)
            await SavePositionAsync(cancellationToken).ConfigureAwait(false);
    }

    private Task SavePositionAsync(CancellationToken cancellationToken) =>
        _position is null || _unsaved == 0 ? Task.CompletedTask : SaveNowAsync(_position, cancellationToken);
}
