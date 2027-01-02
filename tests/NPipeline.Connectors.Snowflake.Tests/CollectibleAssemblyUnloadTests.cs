using AwesomeAssertions;
using NPipeline.Connectors.Mapping;
using NPipeline.Connectors.Snowflake.Mapping;
using NPipeline.Connectors.Sql;
using NPipeline.Tests.Common;
using SnowflakeDbParameter = Snowflake.Data.Client.SnowflakeDbParameter;

namespace NPipeline.Connectors.Snowflake.Tests;

/// <summary>Writing a plugin's records must not keep its collectible assembly loaded. Nothing here connects to Snowflake.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData(nameof(Plugin.BindParameters))]
    [InlineData(nameof(Plugin.CreateNodesWithOwnNaming))]
    public async Task Assembly_unloads_after(string action)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), action);

        unloaded.Should().BeTrue();
    }

    // No assertion library in here: they cache the types they compare.
    public static class Plugin
    {
        public static void BindParameters()
        {
            foreach (var column in SqlWritePlan<Order>.For(SnowflakeShape.Write(ColumnNamingPolicy.SnakeCaseUpper)).Columns)
            {
                SnowflakeDialect.Instance.Bind(new SnowflakeDbParameter(), column, null, 1);
            }
        }

        public static void CreateNodesWithOwnNaming()
        {
            var naming = ColumnNamingPolicy.Custom(name => $"x_{name}");

            _ = SnowflakeConnector.Sink<SharedRecord>("x", "T", o => o with { Naming = naming });
            _ = SnowflakeConnector.Source<SharedRecord>("x", "SELECT 1", o => o with { Naming = naming });
        }
    }

    public sealed class Order : SharedRecord
    {
        [SnowflakeColumn("TOTAL")]
        public int Total { get; set; }
    }
}
