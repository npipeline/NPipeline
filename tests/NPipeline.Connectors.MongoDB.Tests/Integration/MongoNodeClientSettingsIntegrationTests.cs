using System.Diagnostics;
using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Pipeline;
using NPipeline.StorageProviders.Models;
using NResilience;

namespace NPipeline.Connectors.MongoDB.Tests.Integration;

/// <summary>
///     <see cref="MongoConfiguration.ReadPreference" /> and <see cref="MongoConfiguration.CommandTimeoutSeconds" />
///     used to reach only the clients of the shared connection pool.
/// </summary>
[Collection(MongoTestCollection.Name)]
public sealed class MongoNodeClientSettingsIntegrationTests(MongoTestContainerFixture fixture)
{
    // Nothing listens here, so an operation fails when the driver gives up selecting a server: 30 seconds by default.
    private const string Unreachable = "mongodb://127.0.0.1:1/?directConnection=true";

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task ReadPreference_ReachesTheServer(bool ownedClient)
    {
        // The server's profiler records the read preference each query arrived with. Profiling is per database.
        var databaseName = $"read_preference_{Guid.NewGuid():N}";
        using var client = new MongoClient(fixture.ConnectionString);
        var database = client.GetDatabase(databaseName);
        await database.GetCollection<BsonDocument>("items").InsertOneAsync(new BsonDocument("_id", 1));
        _ = await database.RunCommandAsync<BsonDocument>(new BsonDocument("profile", 2));

        var configuration = new MongoConfiguration
        {
            DatabaseName = databaseName,
            CollectionName = "items",
            ReadPreference = ReadPreferenceMode.SecondaryPreferred,
        };

        await using var source = ownedClient
            ? new MongoSourceNode<Item>(fixture.ConnectionString, configuration)
            : new MongoSourceNode<Item>(client, configuration);

        (await source.OpenStream(new PipelineContext(), CancellationToken.None).ToListAsync()).Should().ContainSingle();

        var query = await database.GetCollection<BsonDocument>("system.profile")
            .Find(new BsonDocument("command.find", "items")).SingleAsync();

        query["command"]["$readPreference"]["mode"].AsString.Should().Be("secondaryPreferred");

        await client.DropDatabaseAsync(databaseName);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CommandTimeoutSeconds_BoundsASourceThatOwnsItsClient(bool fromUri)
    {
        var configuration = UnreachableConfiguration();

        await using var source = fromUri
            ? new MongoSourceNode<Item>(StorageUri.Parse(Unreachable), configuration)
            : new MongoSourceNode<Item>(Unreachable, configuration);

        await AssertFailsPromptlyAsync(async () =>
            _ = await source.OpenStream(new PipelineContext(), CancellationToken.None).ToListAsync());
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task CommandTimeoutSeconds_BoundsASinkThatOwnsItsClient(bool fromUri)
    {
        var configuration = UnreachableConfiguration();

        await using var sink = fromUri
            ? new MongoSinkNode<Item>(StorageUri.Parse(Unreachable), configuration)
            : new MongoSinkNode<Item>(Unreachable, configuration);

        await using var input = new DataStream<Item>(new[] { new Item { Id = 1 } }.ToAsyncEnumerable(), "test");

        await AssertFailsPromptlyAsync(() => sink.ConsumeAsync(input, new PipelineContext(), CancellationToken.None));
    }

    private static MongoConfiguration UnreachableConfiguration() =>
        new()
        {
            DatabaseName = "db",
            CollectionName = "items",
            CommandTimeoutSeconds = 1,
            Resilience = Resilience.None,
        };

    private static async Task AssertFailsPromptlyAsync(Func<Task> operation)
    {
        var elapsed = Stopwatch.StartNew();

        _ = await operation.Should().ThrowAsync<Exception>();

        elapsed.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(15));
    }

    private sealed class Item
    {
        [Attributes.MongoField("_id")]
        public int Id { get; set; }
    }
}
