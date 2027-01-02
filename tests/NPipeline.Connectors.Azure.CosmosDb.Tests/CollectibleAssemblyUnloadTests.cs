using System.Text.Json;
using AwesomeAssertions;
using NPipeline.Connectors.Azure.CosmosDb.Mapping;
using NPipeline.Connectors.Azure.CosmosDb.Nodes;
using NPipeline.Tests.Common;

namespace NPipeline.Connectors.Azure.CosmosDb.Tests;

/// <summary>Mapping a plugin's records must not keep its collectible assembly loaded.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData(nameof(Plugin.MapDocuments))]
    [InlineData(nameof(Plugin.MapRows))]
    public async Task Assembly_UnloadsAfter(string action)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), action);

        unloaded.Should().BeTrue();
    }

    // No assertion library in here: they cache the types they compare.
    public static class Plugin
    {
        public static void MapDocuments()
        {
            using var document = JsonDocument.Parse("""{ "Id": 1, "Status": 1, "Address": { "Street": "s" } }""");
            var row = new CosmosRow(document.RootElement);

            Check(CosmosMapperBuilder.Build<Order>()(row));
            Check(row.TryGetWithDiagnostics<Address>("Address", out var address, out _) && address is { Street: "s" });
        }

        public static void MapRows()
        {
            var row = new Dictionary<string, object?> { ["Id"] = 1, ["Status"] = "Active", ["Address"] = new Address { Street = "s" } };

            Check(CosmosAdapterNodeMapper<Order>.Map(row, null, false));
            Check(CosmosMapperBuilder.Build<Status>()(new CosmosRow(new Dictionary<string, object?> { ["Status"] = 1L })) == Status.Active);
        }

        private static void Check(Order? order) => Check(order is { Id: 1, Status: Status.Active, Address.Street: "s" });

        private static void Check(bool condition)
        {
            if (!condition)
                throw new InvalidOperationException("The plugin mapped the wrong values.");
        }
    }

    public enum Status
    {
        Pending,
        Active,
    }

    public sealed class Address
    {
        public string? Street { get; set; }
    }

    public sealed class Order : SharedRecord
    {
        public Status Status { get; set; }

        public Address? Address { get; set; }
    }
}
