using NPipeline.Connectors.Database.RoundTrip.Tests.Harnesses;
using NPipeline.Connectors.Database.RoundTrip.Tests.Models;
using NPipeline.Connectors.DuckDB;
using NPipeline.Connectors.DuckDB.Configuration;
using NPipeline.Connectors.Mapping;
using NPipeline.Connectors.MySql;
using NPipeline.Connectors.Postgres;
using NPipeline.Connectors.SqlServer;
using NPipeline.Tests.Common;

namespace NPipeline.Connectors.Database.RoundTrip.Tests;

/// <summary>What a plugin runs in the unload tests. It uses no assertion library: they cache the types they compare.</summary>
public static class PluginRoundTrip
{
    public static async Task RunAsync(string database, string connectionString, string mode)
    {
        DatabaseHarness harness = database switch
        {
            "SQL Server" => new SqlServerHarness(connectionString),
            "Postgres" => new PostgresHarness(connectionString),
            "MySQL" => new MySqlHarness(connectionString),
            "DuckDB" => new DuckDBHarness(),
            _ => throw new ArgumentOutOfRangeException(nameof(database)),
        };

        using var file = harness as IDisposable;

        EnumRow[] rows = [new() { Id = 1, Status = Status.Active }, new() { Id = 2, Optional = Status.Suspended }];
        await CheckAsync(harness, mode, EnumRow.Columns, rows);
        await CheckAsync(harness, mode, NullableRow.Columns, [new NullableRow { Id = 1, Note = "note" }]);
    }

    /// <summary>Creates the nodes, which is when a naming policy reaches the connectors' caches. Nothing connects.</summary>
    public static void CreateNodesWithOwnNaming()
    {
        const string server = "Server=localhost";
        var naming = ColumnNamingPolicy.Custom(name => $"x_{name}");

        _ = SqlServerConnector.Sink<SharedRecord>(server, "t", o => o with { Naming = naming });
        _ = SqlServerConnector.Source<SharedRecord>(server, "SELECT 1", o => o with { Naming = naming });
        _ = PostgresConnector.Sink<SharedRecord>("Host=localhost", "t", o => o with { Naming = naming });
        _ = PostgresConnector.Source<SharedRecord>("Host=localhost", "SELECT 1", o => o with { Naming = naming });
        _ = MySqlNodes.Sink<SharedRecord>(server, "t", o => o with { Naming = naming });
        _ = MySqlNodes.Source<SharedRecord>(server, "SELECT 1", o => o with { Naming = naming });
        _ = DuckDBConnector.Sink<SharedRecord>(DuckDBDatabase.InMemory, "t", o => o with { Naming = naming });
        _ = DuckDBConnector.Source<SharedRecord>(DuckDBDatabase.InMemory, "SELECT 1", o => o with { Naming = naming });
    }

    private static async Task CheckAsync<T>(DatabaseHarness harness, string mode, Column[] columns, T[] rows)
    {
        var table = await harness.CreateTableAsync(columns);
        await harness.WriteAsync(table, rows, new WriteSettings { Mode = Enum.Parse<WriteMode>(mode) });
        var read = await harness.ReadAsync<T>(harness.SelectAll(table));
        await harness.ExecuteAsync($"DROP TABLE {harness.Quote(table)}");

        if (!read.SequenceEqual(rows))
            throw new InvalidOperationException("The plugin read back different rows.");
    }
}

public sealed class PluginNamingTests
{
    [Fact]
    public async Task A_plugin_assembly_unloads_after_creating_nodes_with_its_own_naming()
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(PluginRoundTrip), nameof(PluginRoundTrip.CreateNodesWithOwnNaming));

        unloaded.Should().BeTrue();
    }
}
