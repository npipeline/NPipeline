using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.Configuration;
using NPipeline.Connectors.MongoDB.Checkpointing;
using NPipeline.Connectors.MongoDB.Reliability;
using NResilience;

namespace NPipeline.Connectors.MongoDB.Configuration;

/// <summary>
///     Configuration settings for MongoDB connector operations.
/// </summary>
public class MongoConfiguration
{
    private const int DefaultBatchSize = 1_000;
    private const int DefaultCommandTimeoutSeconds = 30;

    /// <summary>
    ///     Has no effect: nothing reads it. Pass the connection string to the node's constructor, or set
    ///     <see cref="DependencyInjection.MongoConnectorOptions.DefaultConnectionString" />.
    /// </summary>
    [Obsolete("Has no effect. Pass the connection string to the node's constructor, or set MongoConnectorOptions.DefaultConnectionString.")]
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    ///     Gets or sets the database name.
    /// </summary>
    public string DatabaseName { get; set; } = string.Empty;

    /// <summary>
    ///     Gets or sets the collection name.
    /// </summary>
    public string CollectionName { get; set; } = string.Empty;

    /// <summary>
    ///     Validates the configuration.
    /// </summary>
    public virtual void Validate()
    {
        if (string.IsNullOrWhiteSpace(DatabaseName))
            throw new InvalidOperationException("DatabaseName cannot be empty.");

        if (string.IsNullOrWhiteSpace(CollectionName))
            throw new InvalidOperationException("CollectionName cannot be empty.");

        ValidateReadSettings();
        ValidateWriteSettings();
        ValidateResilienceSettings();
        ValidateCheckpointSettings();
    }

    /// <summary>
    ///     Validates read-related settings.
    /// </summary>
    internal void ValidateReadSettings()
    {
        if (BatchSize <= 0)
            throw new ArgumentException("BatchSize must be greater than zero.", nameof(BatchSize));

        if (CommandTimeoutSeconds <= 0)
            throw new ArgumentException("CommandTimeoutSeconds must be greater than zero.", nameof(CommandTimeoutSeconds));
    }

    /// <summary>
    ///     Validates write-related settings.
    /// </summary>
    internal void ValidateWriteSettings()
    {
        if (WriteBatchSize <= 0)
            throw new ArgumentException("WriteBatchSize must be greater than zero.", nameof(WriteBatchSize));

        if (WriteStrategy == MongoWriteStrategy.Upsert &&
            UpsertKeyFields.Length == 0)
        {
            throw new ArgumentException(
                "UpsertKeyFields must be provided when WriteStrategy is Upsert.",
                nameof(UpsertKeyFields));
        }

        if (OnDuplicate == OnDuplicateAction.Overwrite &&
            UpsertKeyFields.Length == 0)
        {
            throw new ArgumentException(
                "UpsertKeyFields must be provided when OnDuplicate is Overwrite.",
                nameof(UpsertKeyFields));
        }
    }

    /// <summary>
    ///     Validates resilience-related settings.
    /// </summary>
    internal void ValidateResilienceSettings()
    {
        ArgumentNullException.ThrowIfNull(Resilience);
        Resilience.Validate();
    }

    /// <summary>
    ///     Validates checkpoint-related settings.
    /// </summary>
    internal void ValidateCheckpointSettings() => ValidateCheckpointSettings(CheckpointStrategy, CheckpointStorage);

    /// <summary>
    ///     Validates checkpoint-related settings against the strategy and storage in use, which a derived source can override.
    /// </summary>
    internal void ValidateCheckpointSettings(CheckpointStrategy strategy, ICheckpointStorage? storage)
    {
        switch (strategy)
        {
            case CheckpointStrategy.None:
                return;
            case CheckpointStrategy.Offset when string.IsNullOrWhiteSpace(CheckpointOffsetField):
                throw new ArgumentException(
                    "CheckpointOffsetField must be provided when using Offset checkpoint strategy.");
            case CheckpointStrategy.KeyBased when CheckpointKeyFields is null or { Length: 0 } || CheckpointKeyFields.Any(string.IsNullOrWhiteSpace):
                throw new ArgumentException(
                    "CheckpointKeyFields must be provided, without blank names, when using KeyBased checkpoint strategy.");
            case CheckpointStrategy.InMemory or CheckpointStrategy.Offset or CheckpointStrategy.KeyBased:
                break;
            case CheckpointStrategy.CDC:
                throw new NotSupportedException(
                    "MongoDB sources don't support CheckpointStrategy.CDC. To read changes, use MongoChangeStreamSourceNode.");
            default:
                throw new NotSupportedException(
                    $"MongoDB sources support CheckpointStrategy None, InMemory, Offset and KeyBased, not {strategy}.");
        }

        var usesCollection = strategy != CheckpointStrategy.InMemory && storage is null && string.IsNullOrWhiteSpace(CheckpointFilePath);

        if (usesCollection && (string.IsNullOrWhiteSpace(CheckpointCollectionName) || CheckpointCollectionName == CollectionName))
        {
            throw new ArgumentException(
                "CheckpointCollectionName must name a collection other than the one being read.");
        }
    }

    /// <summary>
    ///     Validates that a source can honour the delivery semantic. Sinks share this configuration but don't use it, so
    ///     <see cref="Validate" /> leaves it out.
    /// </summary>
    internal static void ValidateDeliverySemantic(DeliverySemantic semantic, CheckpointStrategy strategy)
    {
        if (semantic == DeliverySemantic.ExactlyOnce)
        {
            throw new NotSupportedException(
                "MongoDB sources don't support DeliverySemantic.ExactlyOnce, because the checkpoint and the sink's writes aren't " +
                "saved together. Use AtLeastOnce with a sink that can repeat a write safely, such as an upsert.");
        }

        if (semantic == DeliverySemantic.AtMostOnce && strategy == CheckpointStrategy.None)
        {
            throw new ArgumentException(
                "DeliverySemantic.AtMostOnce needs a CheckpointStrategy. Without one, every run reads every document again.");
        }
    }

    #region Read Properties

    /// <summary>
    ///     Gets or sets the batch size for reading documents.
    ///     Default is 1000.
    /// </summary>
    public int BatchSize { get; set; } = DefaultBatchSize;

    /// <summary>
    ///     Gets or sets whether to disable cursor timeout for long-running queries.
    ///     Default is false.
    /// </summary>
    public bool NoCursorTimeout { get; set; }

    /// <summary>
    ///     Gets or sets the read preference for the source's queries. Writes always go to the primary.
    ///     Default is null, which uses the client's read preference.
    /// </summary>
    public ReadPreferenceMode? ReadPreference { get; set; }

    /// <summary>
    ///     Gets or sets the client's timeout in seconds for selecting a server, for connecting, and for each network
    ///     read or write. Default is 30 seconds.
    /// </summary>
    /// <remarks>
    ///     A timeout belongs to the client, so this applies to the clients the connector creates: those of the shared
    ///     connection pool, and those of nodes created with a connection string or storage URI. Such a node applies it
    ///     only if you set it, and otherwise keeps the timeouts of the connection string. A node that is given a client
    ///     uses that client's timeouts.
    /// </remarks>
    public int CommandTimeoutSeconds
    {
        get => ExplicitCommandTimeoutSeconds ?? DefaultCommandTimeoutSeconds;
        set => ExplicitCommandTimeoutSeconds = value;
    }

    /// <summary>
    ///     Gets <see cref="CommandTimeoutSeconds" /> if it was set, or null if it still has its default.
    /// </summary>
    internal int? ExplicitCommandTimeoutSeconds { get; private set; }

    /// <summary>
    ///     Has no effect: the source always streams.
    /// </summary>
    [Obsolete("Has no effect. The source always streams.")]
    public bool StreamResults { get; set; } = true;

    #endregion

    #region Write Properties

    /// <summary>
    ///     Gets or sets the write strategy used by the sink.
    ///     Default is BulkWrite.
    /// </summary>
    public MongoWriteStrategy WriteStrategy { get; set; } = MongoWriteStrategy.BulkWrite;

    /// <summary>
    ///     Gets or sets the batch size for batched writes.
    ///     Default is 1000.
    /// </summary>
    public int WriteBatchSize { get; set; } = DefaultBatchSize;

    /// <summary>
    ///     Gets or sets whether writes should be executed in order.
    ///     When false (the default), MongoDB may reorder writes for better throughput.
    /// </summary>
    public bool OrderedWrites { get; set; }

    /// <summary>
    ///     Gets or sets the action to take when a duplicate key is encountered by the InsertMany and BulkWrite
    ///     strategies. Default is Fail. The Upsert strategy doesn't use it.
    /// </summary>
    public OnDuplicateAction OnDuplicate { get; set; } = OnDuplicateAction.Fail;

    /// <summary>
    ///     Gets or sets the top-level document fields that identify the document to replace.
    ///     Required when <see cref="WriteStrategy" /> is Upsert or <see cref="OnDuplicate" /> is Overwrite.
    ///     Defaults to ["_id"].
    /// </summary>
    /// <remarks>
    ///     These are the names of fields in the mapped document, not of .NET properties. Every document must contain all
    ///     of them, and they can't all be null: the sink fails a document without a usable key, rather than replace an
    ///     unrelated document.
    /// </remarks>
    public string[] UpsertKeyFields { get; set; } = ["_id"];

    #endregion

    #region Resilience Properties

    /// <summary>
    ///     Gets or sets how the sink retries a batch write. Defaults to <see cref="MongoConnectorResilience.Default" />:
    ///     four attempts with jittered exponential backoff from one second up to 30 seconds, retrying connection
    ///     failures, server selection timeouts, and retryable server errors. Use
    ///     <see cref="NResilience.Resilience.None" /> to turn retries off.
    /// </summary>
    /// <remarks>
    ///     The sink maps each batch once and gives every inserted document an <c>_id</c> before the first attempt, so a
    ///     retry re-sends the same documents: a document an earlier attempt already wrote is reported as a duplicate key
    ///     (skipped when <see cref="OnDuplicate" /> is <see cref="OnDuplicateAction.Ignore" />, replaced when it is
    ///     <see cref="OnDuplicateAction.Overwrite" />) rather than inserted twice. A bulk write that reported write errors is never retried.
    /// </remarks>
    public Resilience Resilience { get; set; } = MongoConnectorResilience.Default;

    /// <summary>
    ///     Gets or sets whether to continue when a document-level error occurs.
    ///     Default is false.
    /// </summary>
    public bool ContinueOnError { get; set; }

    /// <summary>
    ///     Gets or sets a handler for document-level errors. Return true to swallow the exception.
    /// </summary>
    public Func<Exception, BsonDocument?, bool>? DocumentErrorHandler { get; set; }

    #endregion

    #region Mapping Properties

    /// <summary>
    ///     Gets or sets whether to perform case-insensitive field matching.
    ///     Default is true.
    /// </summary>
    public bool CaseInsensitiveMapping { get; set; } = true;

    /// <summary>
    ///     Gets or sets whether to cache mapping metadata and compiled delegates.
    ///     Default is true.
    /// </summary>
    public bool CacheMappingMetadata { get; set; } = true;

    /// <summary>
    ///     Gets or sets whether to throw on mapping errors.
    ///     Default is true.
    /// </summary>
    public bool ThrowOnMappingError { get; set; } = true;

    #endregion

    #region Checkpoint Properties

    /// <summary>
    ///     Gets or sets which documents a source reads again after a run that didn't finish. Used only with a
    ///     <see cref="CheckpointStrategy" />, and only by <see cref="Nodes.MongoSourceNode{T}" />.
    ///     Default is AtLeastOnce.
    /// </summary>
    /// <remarks>
    ///     <see cref="Connectors.Configuration.DeliverySemantic.AtLeastOnce" /> saves a checkpoint when
    ///     <see cref="CheckpointSaving" /> says, so the next run can repeat documents.
    ///     <see cref="Connectors.Configuration.DeliverySemantic.AtMostOnce" /> saves it before documents are handed on, so the next
    ///     run can miss some but never repeats one.
    ///     <see cref="Connectors.Configuration.DeliverySemantic.ExactlyOnce" /> isn't supported.
    /// </remarks>
    public DeliverySemantic DeliverySemantic { get; set; } = DeliverySemantic.AtLeastOnce;

    /// <summary>
    ///     Gets or sets how a source records what it has read, so that the next read starts after it.
    ///     Default is None: every run reads every document.
    /// </summary>
    /// <remarks>
    ///     <see cref="Connectors.Configuration.CheckpointStrategy.Offset" /> uses <see cref="CheckpointOffsetField" />, and
    ///     <see cref="Connectors.Configuration.CheckpointStrategy.KeyBased" /> uses <see cref="CheckpointKeyFields" />.
    ///     <see cref="Connectors.Configuration.CheckpointStrategy.InMemory" /> uses whichever of them is set, or else
    ///     <c>_id</c>, and keeps the checkpoint in the source node. Cursor and CDC aren't supported.
    ///     With a checkpoint, the source reads documents in ascending order of those fields, then of <c>_id</c>.
    /// </remarks>
    public CheckpointStrategy CheckpointStrategy { get; set; } = CheckpointStrategy.None;

    /// <summary>
    ///     Gets or sets where checkpoints are kept. When null, they're kept in <see cref="CheckpointFilePath" /> if it's set,
    ///     or else in <see cref="CheckpointCollectionName" />. The InMemory strategy uses neither.
    /// </summary>
    public ICheckpointStorage? CheckpointStorage { get; set; }

    /// <summary>
    ///     Gets or sets when a checkpoint is saved with
    ///     <see cref="Connectors.Configuration.DeliverySemantic.AtLeastOnce" />.
    ///     Default is WhenRunSucceeds, so a failed run never makes the next one miss a document.
    /// </summary>
    public CheckpointSaving CheckpointSaving { get; set; } = CheckpointSaving.WhenRunSucceeds;

    /// <summary>
    ///     Gets or sets how often a checkpoint is saved while reading. Used only with
    ///     <see cref="Connectors.Configuration.CheckpointSaving.WhileReading" /> and with
    ///     <see cref="Connectors.Configuration.DeliverySemantic.AtMostOnce" />.
    /// </summary>
    /// <remarks>
    ///     With <see cref="Connectors.Configuration.DeliverySemantic.AtMostOnce" />, the row count is how many documents each save
    ///     covers, up to one cursor batch, and the time interval isn't used.
    /// </remarks>
    public CheckpointIntervalConfiguration CheckpointInterval { get; set; } = new();

    /// <summary>
    ///     Gets or sets the directory that holds checkpoint files when <see cref="CheckpointStorage" /> is null.
    /// </summary>
    public string? CheckpointFilePath { get; set; }

    /// <summary>
    ///     Gets or sets the collection, in the database being read, that holds checkpoints when neither
    ///     <see cref="CheckpointStorage" /> nor <see cref="CheckpointFilePath" /> is set.
    ///     Default is <c>pipeline_checkpoints</c>.
    /// </summary>
    public string CheckpointCollectionName { get; set; } = MongoCheckpointStorage.DefaultCollectionName;

    /// <summary>
    ///     Gets or sets the field that the Offset strategy orders and resumes by. Its value must grow: a document that arrives
    ///     later with a lower value isn't read. A dotted path names a nested field.
    /// </summary>
    public string? CheckpointOffsetField { get; set; }

    /// <summary>
    ///     Gets or sets the fields that the KeyBased strategy orders and resumes by, most significant first.
    /// </summary>
    public string[]? CheckpointKeyFields { get; set; }

    #endregion
}
