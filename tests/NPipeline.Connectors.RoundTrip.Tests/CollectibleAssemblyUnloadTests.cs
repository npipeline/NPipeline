using NPipeline.Connectors.Json;
using NPipeline.Connectors.Mapping;
using NPipeline.Connectors.Parquet;
using NPipeline.Connectors.RoundTrip.Tests.Harnesses;
using NPipeline.Connectors.RoundTrip.Tests.Models;
using NPipeline.Tests.Common;

namespace NPipeline.Connectors.RoundTrip.Tests;

/// <summary>Writing and reading a plugin's records must not keep its collectible assembly loaded.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData("csv")]
    [InlineData("json")]
    [InlineData("ndjson")]
    [InlineData("excel")]
    [InlineData("parquet")]
    [InlineData("http")]
    public async Task Assembly_unloads_after_a_round_trip(string format)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.RoundTripAsync), format);

        unloaded.Should().BeTrue();
    }

    [Theory]
    [InlineData(nameof(Plugin.DoNothing))]
    [InlineData(nameof(Plugin.NestedJsonAsync))]
    [InlineData(nameof(Plugin.ParquetListsAsync))]
    [InlineData(nameof(Plugin.OwnNamingAsync))]
    public async Task Assembly_unloads_after(string action)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), action);

        unloaded.Should().BeTrue();
    }

    // No assertion library in here: they cache the types they compare.
    public static class Plugin
    {
        public static void DoNothing()
        {
        }

        public static async Task RoundTripAsync(string format)
        {
            ConnectorHarness harness = format switch
            {
                "csv" => new CsvHarness(),
                "json" => new JsonHarness(JsonFormat.Array),
                "ndjson" => new JsonHarness(JsonFormat.NewlineDelimited),
                "excel" => new ExcelHarness(),
                "parquet" => new ParquetHarness(),
                "http" => new HttpHarness(),
                _ => throw new ArgumentOutOfRangeException(nameof(format)),
            };

            var read = await harness.RoundTripAsync([
                new Order { Id = 1, Name = "a", Status = Status.Active },
                new Order { Id = 2, Name = "b", Optional = Status.Suspended },
            ]);

            Check(read is [{ Id: 1, Name: "a", Status: Status.Active, Optional: null }, { Id: 2, Name: "b", Optional: Status.Suspended }]);
        }

        public static async Task NestedJsonAsync()
        {
            var harness = new JsonHarness(JsonFormat.Array);
            var read = await harness.RoundTripAsync([new NestedRecord { Id = 1, Address = new Address { Street = "s" } }]);

            var mapped = await NodeRunner.ReadAsync(JsonConnector.Source(harness.Uri, row => new NestedRecord { Address = row.Get<Address>("address") }, o => o with { Provider = harness.Provider }));

            Check(read is [{ Address.Street: "s" }] && mapped is [{ Address.Street: "s" }]);
        }

        public static async Task ParquetListsAsync()
        {
            var read = await new ParquetHarness().RoundTripAsync([new EnumList { Id = 1, Values = [Status.Active, Status.Suspended] }]);

            Check(read is [{ Values: [Status.Active, Status.Suspended] }]);
        }

        public static async Task OwnNamingAsync()
        {
            var harness = new ParquetHarness();
            var naming = ColumnNamingPolicy.Custom(name => $"x_{name}");

            await NodeRunner.WriteAsync(ParquetConnector.Sink<SharedRecord>(harness.Uri, o => o with { Provider = harness.Provider, Naming = naming }),
                [new SharedRecord { Id = 1, Name = "a" }]);

            var read = await NodeRunner.ReadAsync(ParquetConnector.Source<SharedRecord>(harness.Uri, o => o with { Provider = harness.Provider, Naming = naming }));

            Check(read is [{ Id: 1, Name: "a" }]);
        }

        private static void Check(bool condition)
        {
            if (!condition)
                throw new InvalidOperationException("The plugin read back different records.");
        }
    }

    public sealed class Order : SharedRecord
    {
        public Status Status { get; set; }

        public Status? Optional { get; set; }
    }

    public sealed class EnumList
    {
        public int Id { get; set; }

        public List<Status>? Values { get; set; }
    }
}
