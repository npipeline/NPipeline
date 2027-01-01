using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.Configuration;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Exceptions;
using NPipeline.Connectors.MongoDB.Mapping;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;
using NPipeline.DataFlow;
using NPipeline.ErrorHandling;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Connectors.MongoDB.Tests.Integration;

/// <summary>
///     The checkpoint settings of <see cref="MongoConfiguration" /> were validated but never used: every run read the
///     whole collection.
/// </summary>
[Collection(MongoTestCollection.Name)]
public sealed class MongoCheckpointIntegrationTests : IAsyncLifetime, IDisposable
{
    private readonly MongoClient _client;
    private readonly string _connectionString;
    private readonly string _databaseName = $"checkpoints_{Guid.NewGuid():N}";
    private readonly IMongoCollection<BsonDocument> _items;

    public MongoCheckpointIntegrationTests(MongoTestContainerFixture fixture)
    {
        _connectionString = fixture.ConnectionString;
        _client = new MongoClient(_connectionString);
        _items = Database.GetCollection<BsonDocument>("items");
    }

    private IMongoDatabase Database => _client.GetDatabase(_databaseName);

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _client.DropDatabaseAsync(_databaseName);

    public void Dispose() => _client.Dispose();

    [Fact]
    public async Task Offset_LaterRun_ReadsOnlyWhatIsNew_InFieldOrder()
    {
        var configuration = Offset("seq");
        await InsertAsync((1, 30), (2, 10), (3, 20));

        (await ReadAsync(configuration)).Should().Equal(2, 3, 1);
        (await ReadAsync(configuration)).Should().BeEmpty();

        await InsertAsync((4, 50), (5, 40));

        (await ReadAsync(configuration)).Should().Equal(5, 4);
    }

    [Fact]
    public async Task Offset_DocumentsThatShareAValue_AreNotSkipped()
    {
        var configuration = Offset("seq", rowInterval: 1);
        await InsertAsync(Enumerable.Range(1, 10).Select(id => (id, 7)).ToArray());

        (await ReadAsync(configuration, stopAfter: 4)).Should().Equal(1, 2, 3, 4);

        (await ReadAsync(configuration)).Should().Equal(4, 5, 6, 7, 8, 9, 10);
    }

    [Fact]
    public async Task Offset_ValuesOfDifferentTypes_AreAllRead()
    {
        // A plain { $gt: value } filter matches only values of the same type, so it would lose the rest.
        await _items.InsertManyAsync(
        [
            new BsonDocument("_id", 1),
            new BsonDocument { { "_id", 2 }, { "seq", BsonNull.Value } },
            new BsonDocument { { "_id", 3 }, { "seq", double.NaN } },
            new BsonDocument { { "_id", 4 }, { "seq", 5 } },
            new BsonDocument { { "_id", 5 }, { "seq", 5L } },
            new BsonDocument { { "_id", 6 }, { "seq", new BsonDecimal128(5.5m) } },
            new BsonDocument { { "_id", 7 }, { "seq", "$seq" } },
            new BsonDocument { { "_id", 8 }, { "seq", new BsonDocument("$literal", 1) } },
            new BsonDocument { { "_id", 9 }, { "seq", ObjectId.GenerateNewId() } },
            new BsonDocument { { "_id", 10 }, { "seq", new BsonDateTime(DateTime.UtcNow) } },
        ]);

        for (var stopAfter = 1; stopAfter <= 10; stopAfter++)
        {
            var configuration = Offset("seq", rowInterval: 1);

            var first = await ReadAsync(configuration, stopAfter);
            var second = await ReadAsync(configuration);

            first.Should().Equal(Enumerable.Range(1, stopAfter));
            second.Should().Equal(Enumerable.Range(stopAfter, 11 - stopAfter), "the run stopped while item {0} was being processed", stopAfter);
        }
    }

    [Fact]
    public async Task KeyBased_ResumesAfterACompositeKey()
    {
        var configuration = Configuration(CheckpointStrategy.KeyBased);
        configuration.CheckpointKeyFields = ["region.code", "seq"];

        await _items.InsertManyAsync(
        [
            Document(1, "b", 1), Document(2, "a", 2), Document(3, "a", 1), Document(4, "b", 2),
        ]);

        (await ReadAsync(configuration)).Should().Equal(3, 2, 1, 4);

        await _items.InsertManyAsync([Document(5, "b", 3), Document(6, "c", 0)]);

        (await ReadAsync(configuration)).Should().Equal(5, 6);

        static BsonDocument Document(int id, string region, int seq) =>
            new() { { "_id", id }, { "region", new BsonDocument("code", region) }, { "seq", seq } };
    }

    [Fact]
    public async Task InMemory_TheSameNodeResumes_AndANewNodeStartsAgain()
    {
        var configuration = Configuration(CheckpointStrategy.InMemory, storage: null);
        await InsertAsync((1, 0), (2, 0));
        await using var node = Source(configuration);

        (await ReadAsync(node)).Should().Equal(1, 2);
        await InsertAsync((3, 0));
        (await ReadAsync(node)).Should().Equal(3);

        (await ReadAsync(configuration)).Should().Equal(1, 2, 3);
    }

    [Fact]
    public async Task None_ReadsEverythingEveryTime()
    {
        var configuration = Configuration(CheckpointStrategy.None);
        await InsertAsync((1, 0), (2, 0));

        (await ReadAsync(configuration)).Should().Equal(1, 2);
        (await ReadAsync(configuration)).Should().Equal(1, 2);
    }

    [Fact]
    public async Task CheckpointInterval_DecidesHowOftenACheckpointIsSaved()
    {
        var storage = new RecordingStorage();
        var configuration = Offset("seq", rowInterval: 3, storage);
        await InsertAsync(Enumerable.Range(1, 8).Select(id => (id, id)).ToArray());

        _ = await ReadAsync(configuration, stopAfter: 8);
        storage.Saves.Should().Be(2);

        (await ReadAsync(configuration)).Should().Equal(7, 8);
    }

    [Fact]
    public async Task CheckpointInterval_Time_SavesWithoutARowInterval()
    {
        var storage = new RecordingStorage();
        var configuration = Offset("seq", rowInterval: 0, storage);
        configuration.CheckpointInterval.TimeInterval = TimeSpan.FromTicks(1);
        await InsertAsync(Enumerable.Range(1, 5).Select(id => (id, id)).ToArray());

        _ = await ReadAsync(configuration, stopAfter: 4);

        storage.Saves.Should().BeGreaterThan(0);
        (await ReadAsync(configuration)).Should().Equal(4, 5);
    }

    [Theory]
    [InlineData(16, false)]
    [InlineData(null, true)]
    public async Task AtLeastOnce_AFailedRun_LosesNothingThatTheSinkHadNotWritten(int? failTransformAt, bool failLastWrite)
    {
        var configuration = Offset("seq");
        await InsertAsync(Enumerable.Range(1, 35).Select(id => (id, id)).ToArray());
        var written = new List<int>();

        var failing = () => RunBatchingPipelineAsync(configuration, written, failTransformAt, failLastWrite);
        _ = await failing.Should().ThrowAsync<PipelineException>();
        written.Should().NotContain(35);

        await RunBatchingPipelineAsync(configuration, written);
        written.Should().Contain(Enumerable.Range(1, 35));

        written.Clear();
        await RunBatchingPipelineAsync(configuration, written);
        written.Should().BeEmpty();
    }

    [Fact]
    public async Task AtLeastOnce_SavingInTheSourceDatabase_WorksWhenTheSourceOwnsItsClient()
    {
        // The checkpoint is saved after the sinks finish, through the client that the run then disposes with the node.
        await InsertAsync((1, 1), (2, 2));
        var written = new List<int>();

        for (var run = 0; run < 2; run++)
        {
            var configuration = Offset("seq");
            configuration.CheckpointStorage = null;
            configuration.DatabaseName = _databaseName;
            await RunBatchingPipelineAsync(new MongoSourceNode<Item>(_connectionString, configuration, customMapper: Map), written);
        }

        written.Should().Equal(1, 2);
    }

    [Fact]
    public async Task WhileReading_AFailedRun_ResumesFromTheLastSavedCheckpoint()
    {
        var configuration = Offset("seq", rowInterval: 3);
        await InsertAsync(Enumerable.Range(1, 10).Select(id => (id, id)).ToArray());
        var processed = new List<int>();

        var failing = () => RunPipelineAsync(configuration, item =>
        {
            if (item.Id == 6)
                throw new InvalidOperationException("boom");

            processed.Add(item.Id);
        });

        _ = await failing.Should().ThrowAsync<Exception>();
        processed.Should().Equal(1, 2, 3, 4, 5);

        processed.Clear();
        await RunPipelineAsync(configuration, item => processed.Add(item.Id));
        processed.Should().Equal(4, 5, 6, 7, 8, 9, 10);
    }

    [Fact]
    public async Task AtMostOnce_NeverHandsADocumentOnTwice()
    {
        var configuration = Offset("seq", rowInterval: 3);
        configuration.DeliverySemantic = DeliverySemantic.AtMostOnce;
        await InsertAsync(Enumerable.Range(1, 10).Select(id => (id, id)).ToArray());

        (await ReadAsync(configuration, stopAfter: 4)).Should().Equal(1, 2, 3, 4);

        (await ReadAsync(configuration)).Should().Equal(7, 8, 9, 10);
        (await ReadAsync(configuration)).Should().BeEmpty();
    }

    [Fact]
    public async Task AtMostOnce_WithoutARowInterval_SavesOncePerCursorBatch()
    {
        var storage = new RecordingStorage();
        var configuration = Offset("seq", rowInterval: 0, storage);
        configuration.DeliverySemantic = DeliverySemantic.AtMostOnce;
        configuration.BatchSize = 4;
        await InsertAsync(Enumerable.Range(1, 10).Select(id => (id, id)).ToArray());

        (await ReadAsync(configuration, stopAfter: 1)).Should().Equal(1);

        storage.Saves.Should().Be(1);
        (await ReadAsync(configuration)).Should().Equal(5, 6, 7, 8, 9, 10);
    }

    [Fact]
    public async Task CheckpointFilePath_KeepsCheckpointsInThatDirectory()
    {
        var directory = Path.Combine(Path.GetTempPath(), $"npipeline-mongo-{Guid.NewGuid():N}");
        var configuration = Offset("seq");
        configuration.CheckpointStorage = null;
        configuration.CheckpointFilePath = directory;
        await InsertAsync((1, 1), (2, 2));

        try
        {
            (await ReadAsync(configuration)).Should().Equal(1, 2);
            Directory.GetFiles(directory, "*.json", SearchOption.AllDirectories).Should().ContainSingle();

            await InsertAsync((3, 3));
            (await ReadAsync(configuration)).Should().Equal(3);
        }
        finally
        {
            if (Directory.Exists(directory))
                Directory.Delete(directory, true);
        }
    }

    [Theory]
    [InlineData(null)]
    [InlineData("my_checkpoints")]
    public async Task WithoutStorageOrPath_CheckpointsGoToACollectionBesideTheSource(string? collectionName)
    {
        var configuration = Offset("seq");
        configuration.CheckpointStorage = null;

        if (collectionName != null)
            configuration.CheckpointCollectionName = collectionName;

        await InsertAsync((1, 1), (2, 2));

        (await ReadAsync(configuration)).Should().Equal(1, 2);

        (await (await Database.ListCollectionNamesAsync()).ToListAsync())
            .Should().BeEquivalentTo("items", collectionName ?? "pipeline_checkpoints");

        await InsertAsync((3, 3));
        (await ReadAsync(configuration)).Should().Equal(3);
    }

    [Fact]
    public async Task Filter_StillAppliesWhenAReadResumes()
    {
        var configuration = Offset("seq");
        var filter = Builders<BsonDocument>.Filter.Ne("_id", 4);
        await InsertAsync((1, 1), (2, 2));

        (await ReadAsync(Source(configuration, filter))).Should().Equal(1, 2);
        await InsertAsync((3, 3), (4, 4), (5, 5));
        (await ReadAsync(Source(configuration, filter))).Should().Equal(3, 5);
    }

    [Fact]
    public async Task ASkippedDocument_StillMovesTheCheckpoint()
    {
        var configuration = Offset("seq");
        configuration.ThrowOnMappingError = false;
        var skipped = 0;
        await InsertAsync((1, 1), (2, 2));

        var mapper = (MongoRow row) =>
        {
            if (row.Document["_id"] == 2)
            {
                skipped++;
                throw new FormatException("unmappable");
            }

            return Map(row);
        };

        (await ReadAsync(Source(configuration, mapper: mapper))).Should().Equal(1);
        (await ReadAsync(Source(configuration, mapper: mapper))).Should().BeEmpty();
        skipped.Should().Be(1);
    }

    [Fact]
    public async Task ASortThatLeadsTheCheckpointOrder_IsAccepted()
    {
        await InsertAsync((1, 2), (2, 1));

        (await ReadAsync(Source(Offset("seq"), sort: Builders<BsonDocument>.Sort.Ascending("seq")))).Should().Equal(2, 1);
    }

    [Theory]
    [InlineData("{ seq: -1 }")]
    [InlineData("{ other: 1 }")]
    [InlineData("{ seq: 1, other: 1 }")]
    [InlineData("{ seq: 1, _id: 1, other: 1 }")]
    public async Task ASortThatDiffersFromTheCheckpointOrder_Fails(string sort)
    {
        var read = () => ReadAsync(Source(Offset("seq"), sort: BsonDocument.Parse(sort)));

        (await read.Should().ThrowAsync<InvalidOperationException>()).WithMessage("*seq*_id*");
    }

    [Theory]
    [InlineData("{ seq: 1, _id: 0 }", "_id")]
    [InlineData("{ other: 1 }", "seq")]
    public async Task AProjectionThatDropsACheckpointField_Fails(string projection, string field)
    {
        await InsertAsync((1, 1));

        var read = () => ReadAsync(Source(Offset("seq"), projection: BsonDocument.Parse(projection), mapper: _ => new Item()));

        (await read.Should().ThrowAsync<MongoConnectorException>()).WithMessage($"*'{field}'*projection*");
    }

    [Fact]
    public async Task ACheckpointFieldThatHoldsAnArray_Fails()
    {
        await _items.InsertOneAsync(new BsonDocument { { "_id", 1 }, { "seq", new BsonArray { 1, 2 } } });

        var read = () => ReadAsync(Offset("seq"));

        (await read.Should().ThrowAsync<MongoConnectorException>()).WithMessage("*'seq'*array*");
    }

    [Theory]
    [InlineData("other")]
    [InlineData("seq,other")]
    public async Task AStoredCheckpointForOtherFields_Fails(string fields)
    {
        var storage = new InMemoryCheckpointStorage();
        await InsertAsync((1, 1));
        _ = await ReadAsync(Offset("seq", storage: storage));

        var changed = Configuration(CheckpointStrategy.KeyBased, storage);
        changed.CheckpointKeyFields = fields.Split(',');
        var read = () => ReadAsync(changed);

        (await read.Should().ThrowAsync<MongoConnectorException>()).WithMessage("*checkpoint*seq*");
    }

    [Fact]
    public async Task AStoredCheckpointThatIsNotReadable_Fails()
    {
        var storage = new RecordingStorage();
        await InsertAsync((1, 1));
        _ = await ReadAsync(Offset("seq", storage: storage));
        storage.Corrupt();

        var read = () => ReadAsync(Offset("seq", storage: storage));

        _ = await read.Should().ThrowAsync<MongoConnectorException>().WithMessage("*checkpoint*");
    }

    [Fact]
    public async Task InAPipeline_EachNodeHasItsOwnCheckpoint()
    {
        var configuration = Offset("seq");
        await InsertAsync((1, 1), (2, 2));
        var first = new List<int>();
        var second = new List<int>();

        await RunPipelineAsync(configuration, item => first.Add(item.Id), "first");
        await RunPipelineAsync(configuration, item => second.Add(item.Id), "second");
        await RunPipelineAsync(configuration, item => first.Add(item.Id), "first");

        first.Should().Equal(1, 2);
        second.Should().Equal(1, 2);
    }

    [Fact]
    public async Task TheCheckpointKey_DoesNotChangeWithTheAssemblyVersion()
    {
        var storage = new RecordingStorage();
        await InsertAsync((1, 1));

        _ = await ReadAsync(Offset("seq", storage: storage));

        storage.Keys.Should().ContainSingle().Which.Should().Contain("items").And.NotContain("Version=");
    }

    [Fact]
    public async Task ADerivedSource_CanOverrideTheCheckpointSettings()
    {
        await InsertAsync((1, 1), (2, 2));
        var storage = new RecordingStorage();
        var configuration = new MongoConfiguration { DatabaseName = _databaseName, CollectionName = "items" };

        (await ReadAsync(new DerivedSource(_client, configuration, storage))).Should().Equal(1, 2);
        (await ReadAsync(new DerivedSource(_client, configuration, storage))).Should().BeEmpty();

        storage.Keys.Should().Equal("my-pipeline|my-source");
    }

    [Fact]
    public async Task ADerivedSource_ThatOverridesToAnUnsupportedSetting_Fails()
    {
        var configuration = new MongoConfiguration { DatabaseName = _databaseName, CollectionName = "items" };
        var source = new DerivedSource(_client, configuration, new RecordingStorage(), CheckpointStrategy.CDC);

        var read = () => ReadAsync(source);

        _ = await read.Should().ThrowAsync<NotSupportedException>();
    }

    [Fact]
    public async Task AFailedSave_FailsTheRead()
    {
        await InsertAsync((1, 1));

        var read = () => ReadAsync(Offset("seq", storage: new ReadOnlyStorage()));

        _ = await read.Should().ThrowAsync<UnauthorizedAccessException>();
    }

    /// <summary>Saves while reading if <paramref name="rowInterval" /> is given, and otherwise when the run succeeds.</summary>
    private static MongoConfiguration Offset(string field, int? rowInterval = null, ICheckpointStorage? storage = null)
    {
        var configuration = Configuration(CheckpointStrategy.Offset, storage ?? new InMemoryCheckpointStorage());
        configuration.CheckpointOffsetField = field;
        configuration.CheckpointSaving = rowInterval is null ? CheckpointSaving.WhenRunSucceeds : CheckpointSaving.WhileReading;
        configuration.CheckpointInterval = new CheckpointIntervalConfiguration { RowCountInterval = rowInterval ?? 1, TimeInterval = TimeSpan.Zero };
        return configuration;
    }

    private static MongoConfiguration Configuration(CheckpointStrategy strategy) => Configuration(strategy, new InMemoryCheckpointStorage());

    private static MongoConfiguration Configuration(CheckpointStrategy strategy, ICheckpointStorage? storage) =>
        new() { CollectionName = "items", CheckpointStrategy = strategy, CheckpointStorage = storage };

    private static Item Map(MongoRow row) => new() { Id = row.Document["_id"].AsInt32 };

    private MongoSourceNode<Item> Source(
        MongoConfiguration configuration,
        FilterDefinition<BsonDocument>? filter = null,
        SortDefinition<BsonDocument>? sort = null,
        ProjectionDefinition<BsonDocument>? projection = null,
        Func<MongoRow, Item>? mapper = null)
    {
        configuration.DatabaseName = _databaseName;
        return new MongoSourceNode<Item>(_client, configuration, filter, sort, projection, mapper ?? Map);
    }

    private async Task<List<int>> ReadAsync(MongoConfiguration configuration, int? stopAfter = null)
    {
        await using var node = Source(configuration);
        return await ReadAsync(node, stopAfter);
    }

    private static async Task<List<int>> ReadAsync(MongoSourceNode<Item> node, int? stopAfter = null)
    {
        var ids = new List<int>();

        await foreach (var item in node.OpenStream(new PipelineContext(), CancellationToken.None))
        {
            ids.Add(item.Id);

            if (ids.Count == stopAfter)
                break;
        }

        return ids;
    }

    private async Task RunPipelineAsync(MongoConfiguration configuration, Action<Item> process, string nodeName = "items-in") =>
        await PipelineRunner.Create().RunAsync(new ReadPipeline(Source(configuration), nodeName, process), new PipelineContext());

    private Task RunBatchingPipelineAsync(MongoConfiguration configuration, List<int> written, int? failTransformAt = null, bool failLastWrite = false) =>
        RunBatchingPipelineAsync(Source(configuration), written, failTransformAt, failLastWrite);

    private static Task RunBatchingPipelineAsync(
        MongoSourceNode<Item> source, List<int> written, int? failTransformAt = null, bool failLastWrite = false) =>
        PipelineRunner.Create().RunAsync(new BatchingPipeline(source, written, failTransformAt, failLastWrite), new PipelineContext());

    private Task InsertAsync(params (int Id, int Seq)[] items) =>
        _items.InsertManyAsync(items.Select(item => new BsonDocument { { "_id", item.Id }, { "seq", item.Seq } }));

    private sealed class Item
    {
        public int Id { get; set; }
    }

    private sealed class ReadPipeline(MongoSourceNode<Item> source, string nodeName, Action<Item> process) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context) =>
            builder.Connect(builder.AddSource(source, nodeName), builder.AddSink(process, "process"));
    }

    private sealed class BatchingPipeline(MongoSourceNode<Item> source, List<int> written, int? failTransformAt, bool failLastWrite) : IPipelineDefinition
    {
        public void Define(PipelineBuilder builder, PipelineContext context)
        {
            var transform = builder.AddTransform(
                (Item item) => item.Id == failTransformAt ? throw new InvalidOperationException("boom") : item, "transform");

            _ = builder.Connect(builder.AddSource(source, "items-in"), transform);
            _ = builder.Connect(transform, builder.AddSink(new BatchingSink(written, failLastWrite), "sink"));
        }
    }

    private sealed class BatchingSink(List<int> written, bool failLastWrite) : SinkNode<Item>
    {
        public override async Task ConsumeAsync(IDataStream<Item> input, PipelineContext context, CancellationToken cancellationToken)
        {
            var batch = new List<int>();

            await foreach (var item in input.WithCancellation(cancellationToken))
            {
                batch.Add(item.Id);

                if (batch.Count < 10)
                    continue;

                written.AddRange(batch);
                batch.Clear();
            }

            if (failLastWrite)
                throw new InvalidOperationException("boom");

            written.AddRange(batch);
        }
    }

    private sealed class DerivedSource(
        IMongoClient client,
        MongoConfiguration configuration,
        ICheckpointStorage storage,
        CheckpointStrategy strategy = CheckpointStrategy.InMemory)
        : MongoSourceNode<Item>(client, configuration, customMapper: Map)
    {
        protected override CheckpointStrategy CheckpointStrategy => strategy;
        protected override ICheckpointStorage CheckpointStorage => storage;
        protected override string PipelineId => "my-pipeline";
        protected override string CheckpointId => "my-source";
    }

    private sealed class ReadOnlyStorage : ICheckpointStorage
    {
        public Task<Checkpoint?> LoadAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) =>
            Task.FromResult<Checkpoint?>(null);

        public Task SaveAsync(string pipelineId, string nodeId, Checkpoint checkpoint, CancellationToken cancellationToken = default) =>
            throw new UnauthorizedAccessException();

        public Task DeleteAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task<bool> ExistsAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class RecordingStorage : ICheckpointStorage
    {
        private readonly Dictionary<string, Checkpoint> _checkpoints = [];

        public int Saves { get; private set; }

        public IReadOnlyCollection<string> Keys => _checkpoints.Keys;

        public Task<Checkpoint?> LoadAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) =>
            Task.FromResult(_checkpoints.GetValueOrDefault($"{pipelineId}|{nodeId}"));

        public Task SaveAsync(string pipelineId, string nodeId, Checkpoint checkpoint, CancellationToken cancellationToken = default)
        {
            Saves++;
            _checkpoints[$"{pipelineId}|{nodeId}"] = checkpoint;
            return Task.CompletedTask;
        }

        public Task DeleteAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default)
        {
            _ = _checkpoints.Remove($"{pipelineId}|{nodeId}");
            return Task.CompletedTask;
        }

        public Task<bool> ExistsAsync(string pipelineId, string nodeId, CancellationToken cancellationToken = default) =>
            Task.FromResult(_checkpoints.ContainsKey($"{pipelineId}|{nodeId}"));

        public void Corrupt()
        {
            foreach (var key in _checkpoints.Keys.ToArray())
                _checkpoints[key] = Checkpoint.Create("12345");
        }
    }
}
