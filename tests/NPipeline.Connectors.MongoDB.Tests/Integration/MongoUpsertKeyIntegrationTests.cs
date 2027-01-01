using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;
using NPipeline.Connectors.MongoDB.Writers;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Pipeline;
using OurMongoWriteException = NPipeline.Connectors.MongoDB.Exceptions.MongoWriteException;

namespace NPipeline.Connectors.MongoDB.Tests.Integration;

/// <summary>
///     An upsert whose document lacks a key field has nothing to match on. It used to match every document, so each
///     write replaced an arbitrary one and the sink reported success.
/// </summary>
[Collection(MongoTestCollection.Name)]
public sealed class MongoUpsertKeyIntegrationTests(MongoTestContainerFixture fixture)
{
    private const string Database = "upsert_keys";

    private static readonly Item[] ThreeItems =
    [
        new() { Id = 1, Label = "a" },
        new() { Id = 2, Label = "b" },
        new() { Id = 3, Label = "c" },
    ];

    [Fact]
    public async Task KeyFieldNamedAfterTheProperty_FailsAndTouchesNothing()
    {
        // The default mapper writes "id", so no document has an "Id" field.
        var (documents, error) = await UpsertAsync(["Id"], ThreeItems);

        error.Should().BeOfType<OurMongoWriteException>()
            .Which.Message.Should().Contain("'Id'").And.Contain("UpsertKeyFields").And.Contain("id, label");

        documents.Should().ContainSingle().Which["label"].AsString.Should().Be("unrelated");
    }

    [Fact]
    public async Task DefaultKeyField_WhenTheModelHasNoMappedId_FailsAndTouchesNothing()
    {
        var (documents, error) = await UpsertAsync(new MongoConfiguration().UpsertKeyFields, ThreeItems);

        error.Should().BeOfType<OurMongoWriteException>().Which.Message.Should().Contain("'_id'");
        documents.Should().ContainSingle().Which["label"].AsString.Should().Be("unrelated");
    }

    [Fact]
    public async Task OneOfSeveralKeyFieldsMissing_FailsInsteadOfMatchingOnTheRest()
    {
        var (documents, error) = await UpsertAsync(["label", "Region"], [new Item { Id = 1, Label = "unrelated" }]);

        error.Should().BeOfType<OurMongoWriteException>().Which.Message.Should().Contain("'Region'");
        documents.Should().ContainSingle().Which.Contains("id").Should().BeFalse();
    }

    [Fact]
    public async Task OnlyNullKeyValues_FailsInsteadOfMatchingDocumentsWithoutTheField()
    {
        var (documents, error) = await UpsertAsync(
            ["code"], ThreeItems, i => new BsonDocument { ["code"] = BsonNull.Value, ["label"] = i.Label });

        error.Should().BeOfType<OurMongoWriteException>().Which.Message.Should().Contain("(code) are all null");
        documents.Should().ContainSingle().Which["label"].AsString.Should().Be("unrelated");
    }

    [Fact]
    public async Task ANullPartOfACompositeKey_StillIdentifiesTheDocument()
    {
        var (documents, error) = await UpsertAsync(
            ["id", "region"],
            [.. ThreeItems, new Item { Id = 1, Label = "a2" }],
            i => new BsonDocument { ["id"] = i.Id, ["region"] = BsonNull.Value, ["label"] = i.Label },
            configure: c => c.OrderedWrites = true);

        error.Should().BeNull();
        documents.Select(d => d["label"].AsString).Should().BeEquivalentTo("unrelated", "a2", "b", "c");
    }

    [Fact]
    public async Task WithContinueOnError_SkipsAndReportsOnlyTheDocumentWithoutTheKey()
    {
        var reported = new List<Exception>();

        var (documents, error) = await UpsertAsync(
            ["id"],
            ThreeItems,
            i => i.Id == 2
                ? new BsonDocument("label", i.Label)
                : new BsonDocument { ["id"] = i.Id, ["label"] = i.Label },
            configure: c =>
            {
                c.ContinueOnError = true;

                c.DocumentErrorHandler = (ex, _) =>
                {
                    reported.Add(ex);
                    return true;
                };
            });

        error.Should().BeNull();
        reported.Should().ContainSingle().Which.Message.Should().Contain("'id'");
        documents.Select(d => d["label"].AsString).Should().BeEquivalentTo("unrelated", "a", "c");
    }

    [Fact]
    public async Task WithACustomFilter_DoesNotNeedTheKeyFields()
    {
        var (documents, error) = await UpsertAsync(
            ["_id"],
            ThreeItems,
            filter: i => Builders<BsonDocument>.Filter.Eq("id", i.Id));

        error.Should().BeNull();
        documents.Select(d => d["label"].AsString).Should().BeEquivalentTo("unrelated", "a", "b", "c");
    }

    [Fact]
    public async Task WriterUsedDirectlyWithNoKeyFields_FailsAndTouchesNothing()
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = await SeedAsync(client);
        var configuration = new MongoConfiguration { DatabaseName = Database, CollectionName = collection.CollectionNamespace.CollectionName };

        var act = () => new MongoUpsertWriter<Item>([]).WriteBatchAsync(collection, ThreeItems, configuration);

        _ = await act.Should().ThrowAsync<OurMongoWriteException>();
        (await collection.Find(FilterDefinition<BsonDocument>.Empty).SingleAsync())["label"].AsString.Should().Be("unrelated");
    }

    private async Task<(List<BsonDocument> Documents, Exception? Error)> UpsertAsync(
        string[] keyFields,
        Item[] items,
        Func<Item, BsonDocument>? mapper = null,
        Func<Item, FilterDefinition<BsonDocument>>? filter = null,
        Action<MongoConfiguration>? configure = null)
    {
        using var client = new MongoClient(fixture.ConnectionString);
        var collection = await SeedAsync(client);

        var configuration = new MongoConfiguration
        {
            DatabaseName = Database,
            CollectionName = collection.CollectionNamespace.CollectionName,
            WriteStrategy = MongoWriteStrategy.Upsert,
            UpsertKeyFields = keyFields,
        };

        configure?.Invoke(configuration);

        await using var sink = new MongoSinkNode<Item>(client, configuration, mapper, filter);
        await using var input = new DataStream<Item>(items.ToAsyncEnumerable(), "test");
        var error = await Record.ExceptionAsync(() => sink.ConsumeAsync(input, new PipelineContext(), CancellationToken.None));

        return (await collection.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(), error);
    }

    private static async Task<IMongoCollection<BsonDocument>> SeedAsync(MongoClient client)
    {
        var collection = client.GetDatabase(Database).GetCollection<BsonDocument>($"col_{Guid.NewGuid():N}");
        await collection.InsertOneAsync(new BsonDocument("label", "unrelated"));
        return collection;
    }

    private sealed class Item
    {
        public int Id { get; set; }

        public string Label { get; set; } = string.Empty;
    }
}
