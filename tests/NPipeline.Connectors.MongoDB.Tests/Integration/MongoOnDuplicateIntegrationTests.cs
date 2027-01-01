using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Pipeline;
using OurMongoWriteException = NPipeline.Connectors.MongoDB.Exceptions.MongoWriteException;

namespace NPipeline.Connectors.MongoDB.Tests.Integration;

[Collection(MongoTestCollection.Name)]
public sealed class MongoOnDuplicateIntegrationTests(MongoTestContainerFixture fixture)
{
    private const string Database = "on_duplicate";

    public static TheoryData<MongoWriteStrategy, bool> InsertStrategies => new()
    {
        { MongoWriteStrategy.InsertMany, false },
        { MongoWriteStrategy.InsertMany, true },
        { MongoWriteStrategy.BulkWrite, false },
        { MongoWriteStrategy.BulkWrite, true },
    };

    // ── Overwrite ─────────────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Overwrite_ReplacesExistingDocumentsAndInsertsTheRest(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);
        await collection.InsertOneAsync(new BsonDocument { ["_id"] = 2, ["label"] = "original", ["extra"] = "x" });

        await WriteAsync(client, Configuration(collection, strategy, ordered, OnDuplicateAction.Overwrite), 1, 2, 3);

        var documents = await AllAsync(collection);
        documents.Select(d => d["_id"].AsInt32).Should().Equal(1, 2, 3);
        documents.Should().OnlyContain(d => d["label"] == "new");
        documents[1].Contains("extra").Should().BeFalse("the whole document is replaced");
    }

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Overwrite_MatchesOnUpsertKeyFields_AndKeepsTheExistingId(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);

        await collection.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(
            Builders<BsonDocument>.IndexKeys.Ascending("code"), new CreateIndexOptions { Unique = true }));

        await collection.InsertOneAsync(new BsonDocument { ["_id"] = "existing", ["code"] = 2, ["label"] = "original" });

        var configuration = Configuration(collection, strategy, ordered, OnDuplicateAction.Overwrite);
        configuration.UpsertKeyFields = ["code"];

        await WriteAsync(client, configuration, i => new BsonDocument { ["code"] = i, ["label"] = "new" }, 1, 2);

        var documents = await AllAsync(collection);
        documents.Should().HaveCount(2).And.OnlyContain(d => d["label"] == "new");
        documents.Single(d => d["code"] == 2)["_id"].AsString.Should().Be("existing");
    }

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Overwrite_WhenTheDocumentLacksAKeyField_FailsAndTouchesNothing(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);
        await collection.InsertOneAsync(new BsonDocument { ["_id"] = 1, ["label"] = "original" });

        var act = () => WriteAsync(
            client,
            Configuration(collection, strategy, ordered, OnDuplicateAction.Overwrite),
            i => new BsonDocument { ["id"] = i, ["label"] = "new" }, 1, 2);

        (await act.Should().ThrowAsync<OurMongoWriteException>()).Which.Message.Should().Contain("'_id'");
        (await AllAsync(collection)).Should().ContainSingle().Which["label"].AsString.Should().Be("original");
    }

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Overwrite_WhenAnotherUniqueIndexConflicts_Fails(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);

        await collection.Indexes.CreateOneAsync(new CreateIndexModel<BsonDocument>(
            Builders<BsonDocument>.IndexKeys.Ascending("label"), new CreateIndexOptions { Unique = true }));

        await collection.InsertOneAsync(new BsonDocument { ["_id"] = 9, ["label"] = "new" });

        var act = () => WriteAsync(client, Configuration(collection, strategy, ordered, OnDuplicateAction.Overwrite), 1);

        (await act.Should().ThrowAsync<OurMongoWriteException>()).Which.WriteErrorCode.Should().Be(11000);
        (await AllAsync(collection)).Should().ContainSingle().Which["_id"].AsInt32.Should().Be(9);
    }

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Overwrite_UsesTheSinksCustomFilter(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);
        await collection.InsertOneAsync(new BsonDocument { ["_id"] = "existing", ["code"] = 2, ["label"] = "original" });

        await using var sink = new MongoSinkNode<Item>(
            client,
            Configuration(collection, strategy, ordered, OnDuplicateAction.Overwrite),
            i => new BsonDocument { ["code"] = i.Value, ["label"] = "new" },
            i => Builders<BsonDocument>.Filter.Eq("code", i.Value));

        await using var input = new DataStream<Item>(new[] { new Item(2) }.ToAsyncEnumerable(), "test");
        await sink.ConsumeAsync(input, new PipelineContext(), CancellationToken.None);

        (await AllAsync(collection)).Should().ContainSingle().Which
            .Should().BeEquivalentTo(new BsonDocument { ["_id"] = "existing", ["code"] = 2, ["label"] = "new" });
    }

    // ── Ignore ────────────────────────────────────────────────────────────────

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Ignore_SkipsOnlyTheDuplicates(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);

        // The first, two adjacent, and the last document of the batch already exist.
        await collection.InsertManyAsync(new[] { 1, 3, 4, 7 }.Select(i => new BsonDocument { ["_id"] = i, ["label"] = "original" }));

        await WriteAsync(client, Configuration(collection, strategy, ordered, OnDuplicateAction.Ignore), 1, 2, 3, 4, 5, 6, 7);

        var documents = await AllAsync(collection);
        documents.Select(d => d["_id"].AsInt32).Should().Equal(1, 2, 3, 4, 5, 6, 7);
        documents.Where(d => d["label"] == "original").Select(d => d["_id"].AsInt32).Should().Equal(1, 3, 4, 7);
    }

    [Theory]
    [InlineData(MongoWriteStrategy.InsertMany)]
    [InlineData(MongoWriteStrategy.BulkWrite)]
    public async Task Ignore_Ordered_ResumesThroughALargeBatchInOrder(MongoWriteStrategy strategy)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);

        await client.GetDatabase(Database).CreateCollectionAsync(
            collection.CollectionNamespace.CollectionName,
            new CreateCollectionOptions<BsonDocument> { Validator = Builders<BsonDocument>.Filter.Ne("_id", 900) });

        // A run of duplicates, then long stretches without one, so the resumed batches shrink and grow again.
        var existing = Enumerable.Range(1, 50).Append(400).ToList();
        await collection.InsertManyAsync(existing.Select(i => new BsonDocument { ["_id"] = i, ["label"] = "original" }));

        var act = () => WriteAsync(
            client, Configuration(collection, strategy, true, OnDuplicateAction.Ignore), Enumerable.Range(1, 1000).ToArray());

        var error = (await act.Should().ThrowAsync<OurMongoWriteException>()).Which;
        error.SuccessfullyWrittenCount.Should().Be(899 - existing.Count);
        error.FailedBatchCount.Should().Be(1000);

        var documents = await collection.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync();
        documents.Select(d => d["_id"].AsInt32).Order().Should().Equal(Enumerable.Range(1, 899));

        documents.Where(d => d["label"] == "new").Select(d => d["_id"].AsInt32)
            .Should().Equal(Enumerable.Range(1, 899).Except(existing), "the documents arrive in order, each once");
    }

    [Theory]
    [MemberData(nameof(InsertStrategies))]
    public async Task Ignore_StillReportsOtherWriteErrorsInTheBatch(MongoWriteStrategy strategy, bool ordered)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = Collection(client);

        // Document 3 breaks the collection's validation rule; document 2 is a duplicate.
        await client.GetDatabase(Database).CreateCollectionAsync(
            collection.CollectionNamespace.CollectionName,
            new CreateCollectionOptions<BsonDocument> { Validator = Builders<BsonDocument>.Filter.Ne("_id", 3) });

        await collection.InsertOneAsync(new BsonDocument { ["_id"] = 2, ["label"] = "original" });

        var act = () => WriteAsync(client, Configuration(collection, strategy, ordered, OnDuplicateAction.Ignore), 1, 2, 3, 4);

        var error = (await act.Should().ThrowAsync<OurMongoWriteException>()).Which;
        var written = (await AllAsync(collection)).Select(d => d["_id"].AsInt32).Except([2]).ToList();

        // An ordered write stops at the first real failure; an unordered one attempts every document.
        written.Should().Equal(ordered
            ? [1]
            : [1, 4]);

        error.SuccessfullyWrittenCount.Should().Be(written.Count);
        error.FailedBatchCount.Should().Be(4);
        error.Message.Should().Contain("validation");
    }

    private static IMongoCollection<BsonDocument> Collection(MongoClient client) =>
        client.GetDatabase(Database).GetCollection<BsonDocument>($"col_{Guid.NewGuid():N}");

    private static MongoConfiguration Configuration(
        IMongoCollection<BsonDocument> collection, MongoWriteStrategy strategy, bool ordered, OnDuplicateAction onDuplicate) =>
        new()
        {
            DatabaseName = Database,
            CollectionName = collection.CollectionNamespace.CollectionName,
            WriteStrategy = strategy,
            OrderedWrites = ordered,
            OnDuplicate = onDuplicate,
        };

    private static Task WriteAsync(MongoClient client, MongoConfiguration configuration, params int[] ids) =>
        WriteAsync(client, configuration, i => new BsonDocument { ["_id"] = i, ["label"] = "new" }, ids);

    private static async Task WriteAsync(MongoClient client, MongoConfiguration configuration, Func<int, BsonDocument> mapper, params int[] ids)
    {
        await using var sink = new MongoSinkNode<Item>(client, configuration, i => mapper(i.Value));
        await using var input = new DataStream<Item>(ids.Select(i => new Item(i)).ToAsyncEnumerable(), "test");
        await sink.ConsumeAsync(input, new PipelineContext(), CancellationToken.None);
    }

    private static Task<List<BsonDocument>> AllAsync(IMongoCollection<BsonDocument> collection) =>
        collection.Find(FilterDefinition<BsonDocument>.Empty).Sort(Builders<BsonDocument>.Sort.Ascending("_id")).ToListAsync();

    private sealed record Item(int Value);
}
