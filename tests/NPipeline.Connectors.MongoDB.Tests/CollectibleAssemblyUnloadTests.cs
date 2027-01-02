using MongoDB.Bson;
using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Mapping;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.Connectors.MongoDB.Tests.Fixtures;
using NPipeline.Pipeline;
using NPipeline.Tests.Common;

namespace NPipeline.Connectors.MongoDB.Tests;

/// <summary>Mapping a plugin's records must not keep its collectible assembly loaded.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Fact]
    public async Task Assembly_UnloadsAfterMappingDocuments()
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.MapDocuments));

        unloaded.Should().BeTrue();
    }

    // No assertion library in here: they cache the types they compare.
    public static class Plugin
    {
        public static void MapDocuments()
        {
            var document = MongoWriteDocumentMapper.Map(new Order { Id = 1, Name = "a", Status = Status.Active });
            document["optional"] = "Active";
            var order = MongoDocumentMapper.Map<Order>(new MongoRow(document));

            Check(order);
        }

        public static async Task RoundTripAsync(string connectionString, string strategy)
        {
            using var client = new MongoClient(connectionString);

            var configuration = new MongoConfiguration
            {
                DatabaseName = "integration",
                CollectionName = $"col_{Guid.NewGuid():N}",
                WriteStrategy = Enum.Parse<MongoWriteStrategy>(strategy),
                UpsertKeyFields = ["id"],
            };

            await using (var sink = new MongoSinkNode<Order>(client, configuration))
            await using (var input = new InMemoryDataStream<Order>([new Order { Id = 1, Name = "a", Status = Status.Active, Optional = Status.Active }]))
            {
                await sink.ConsumeAsync(input, new PipelineContext(), CancellationToken.None);
            }

            await using var source = new MongoSourceNode<Order>(client, configuration);
            var read = new List<Order>();

            await foreach (var order in source.OpenStream(new PipelineContext(), CancellationToken.None))
            {
                read.Add(order);
            }

            Check(read.Single());
        }

        private static void Check(Order order)
        {
            if (order is not { Id: 1, Name: "a", Status: Status.Active, Optional: Status.Active })
                throw new InvalidOperationException("The plugin mapped the wrong values.");
        }
    }

    public enum Status
    {
        Pending,
        Active,
    }

    public sealed class Order : SharedRecord
    {
        public Status Status { get; set; }

        public Status? Optional { get; set; }
    }
}

/// <summary>The same, through the nodes and the MongoDB driver.</summary>
[Collection(MongoTestCollection.Name)]
public sealed class CollectibleAssemblyUnloadIntegrationTests(MongoTestContainerFixture fixture)
{
    [Theory]
    [InlineData(nameof(MongoWriteStrategy.InsertMany))]
    [InlineData(nameof(MongoWriteStrategy.Upsert))]
    [InlineData(nameof(MongoWriteStrategy.BulkWrite))]
    public async Task Assembly_UnloadsAfterARoundTrip(string strategy)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(
            typeof(CollectibleAssemblyUnloadTests.Plugin), nameof(CollectibleAssemblyUnloadTests.Plugin.RoundTripAsync), fixture.ConnectionString, strategy);

        unloaded.Should().BeTrue();
    }
}
