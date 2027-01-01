using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.MongoDB.Checkpointing;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;

namespace NPipeline.Connectors.MongoDB.Tests.Integration;

[Collection(MongoTestCollection.Name)]
public sealed class MongoCheckpointStorageIntegrationTests : IAsyncLifetime, IDisposable
{
    private readonly MongoClient _client;
    private readonly IMongoDatabase _database;
    private readonly MongoCheckpointStorage _storage;

    public MongoCheckpointStorageIntegrationTests(MongoTestContainerFixture fixture)
    {
        _client = new MongoClient(fixture.ConnectionString);
        _database = _client.GetDatabase($"checkpoint_storage_{Guid.NewGuid():N}");
        _storage = new MongoCheckpointStorage(_database);
    }

    public Task InitializeAsync() => Task.CompletedTask;

    public Task DisposeAsync() => _client.DropDatabaseAsync(_database.DatabaseNamespace.DatabaseName);

    public void Dispose() => _client.Dispose();

    [Fact]
    public async Task ACheckpoint_IsLoadedAsItWasSaved()
    {
        var timestamp = new DateTimeOffset(2027, 1, 1, 12, 30, 0, 123, TimeSpan.FromHours(10));
        var checkpoint = new Checkpoint("value", timestamp, new Dictionary<string, string> { ["a.b"] = "1", ["$c"] = "2" });

        await _storage.SaveAsync("pipeline", "node", checkpoint);

        (await _storage.LoadAsync("pipeline", "node")).Should().BeEquivalentTo(checkpoint);
    }

    [Fact]
    public async Task Saving_ReplacesTheCheckpointOfThatNodeOnly()
    {
        await _storage.SaveAsync("pipeline", "node", Checkpoint.Create("1", new Dictionary<string, string> { ["old"] = "x" }));
        await _storage.SaveAsync("pipeline", "other", Checkpoint.Create("other"));
        await _storage.SaveAsync("pipeline", "node", Checkpoint.Create("2"));

        var loaded = await _storage.LoadAsync("pipeline", "node");
        loaded!.Value.Should().Be("2");
        loaded.Metadata.Should().BeNull();
        (await _storage.LoadAsync("pipeline", "other"))!.Value.Should().Be("other");
        (await _database.GetCollection<BsonDocument>("pipeline_checkpoints").CountDocumentsAsync(new BsonDocument())).Should().Be(2);
    }

    [Fact]
    public async Task ADeletedCheckpoint_IsGone()
    {
        (await _storage.ExistsAsync("pipeline", "node")).Should().BeFalse();
        (await _storage.LoadAsync("pipeline", "node")).Should().BeNull();

        await _storage.SaveAsync("pipeline", "node", Checkpoint.Create("1"));
        (await _storage.ExistsAsync("pipeline", "node")).Should().BeTrue();

        await _storage.DeleteAsync("pipeline", "node");
        (await _storage.ExistsAsync("pipeline", "node")).Should().BeFalse();
    }
}
