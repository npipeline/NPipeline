using System.Data;
using AwesomeAssertions;
using NPipeline.Connectors.Attributes;
using NPipeline.Connectors.Mapping;
using NPipeline.Connectors.Messaging;
using NPipeline.Connectors.Tests.Sql;
using NPipeline.Tests.Common;
using Xunit;

namespace NPipeline.Connectors.Tests;

/// <summary>
///     Mapping records, converting values and serializing messages must not keep a collectible (plugin) assembly loaded.
/// </summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData(nameof(Plugin.WriteRecordsAsync))]
    [InlineData(nameof(Plugin.ReadRecordsAsync))]
    [InlineData(nameof(Plugin.ReadAndWriteEnumsAsync))]
    [InlineData(nameof(Plugin.MapSharedRecordsWithOwnNamingAsync))]
    [InlineData(nameof(Plugin.MapSharedRecordsWithOwnHooks))]
    [InlineData(nameof(Plugin.MapSharedRecordsWithOwnFields))]
    [InlineData(nameof(Plugin.ConvertText))]
    [InlineData(nameof(Plugin.SerializeMessages))]
    public async Task Assembly_unloads_after(string action)
    {
        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), action);

        unloaded.Should().BeTrue();
    }

    // No assertion library in here: they cache the types they compare.
    public static class Plugin
    {
        public static async Task WriteRecordsAsync()
        {
            var database = new FakeDatabase();
            Order[] orders = [new() { Id = 1, Status = Status.Active }, new() { Id = 2, Optional = Status.Active }];

            await SqlNodeRunner.WriteAsync(new TestSink<Order>(new TestWriteOptions { Database = database, Table = "orders" }), orders);
            await SqlNodeRunner.WriteAsync(new TestSink<Positional>(new TestWriteOptions { Database = database, Table = "orders" }), [new Positional(1, Status.Active)]);

            Check(database.Committed.Count == 2);
        }

        public static async Task ReadRecordsAsync()
        {
            var database = new FakeDatabase { QueryResult = Table(("Id", typeof(int)), ("Status", typeof(int)), ("Optional", typeof(string))) };
            _ = database.QueryResult.Rows.Add(1, 1, "Active");

            var order = (await SqlNodeRunner.ReadAsync(new TestSource<Order>(Read(database)))).Single();
            var positional = (await SqlNodeRunner.ReadAsync(new TestSource<Positional>(Read(database)))).Single();
            var manual = (await SqlNodeRunner.ReadAsync(new TestSource<Order>(Read(database), row => new Order { Status = row.Get<Status>("Status") }))).Single();

            Check(order is { Id: 1, Status: Status.Active, Optional: Status.Active });
            Check(positional == new Positional(1, Status.Active));
            Check(manual.Status == Status.Active);
        }

        public static async Task ReadAndWriteEnumsAsync()
        {
            var database = new FakeDatabase { QueryResult = Table(("Value", typeof(int))) };
            _ = database.QueryResult.Rows.Add(1);

            await SqlNodeRunner.WriteAsync(new TestSink<Status>(new TestWriteOptions { Database = database, Table = "statuses" }), [Status.Active]);

            Check((await SqlNodeRunner.ReadAsync(new TestSource<Status>(Read(database)))).Single() == Status.Active);
        }

        public static async Task MapSharedRecordsWithOwnNamingAsync()
        {
            var database = new FakeDatabase { QueryResult = Table(("x_Id", typeof(int)), ("x_Name", typeof(string))) };
            _ = database.QueryResult.Rows.Add(1, "a");
            var naming = ColumnNamingPolicy.Custom(name => $"x_{name}");

            await SqlNodeRunner.WriteAsync(new TestSink<SharedRecord>(new TestWriteOptions { Database = database, Table = "shared", Naming = naming }), [new SharedRecord()]);
            var read = (await SqlNodeRunner.ReadAsync(new TestSource<SharedRecord>(Read(database) with { Naming = naming }))).Single();

            Check(read is { Id: 1, Name: "a" });
            Check(RecordShape.For<SharedRecord>(new RecordShapeOptions { Naming = new OwnPolicy() }).Members[0].ColumnName == "own");
        }

        public static void MapSharedRecordsWithOwnHooks()
        {
            var renamed = RecordShape.For<SharedRecord>(new RecordShapeOptions { ColumnName = member => $"own_{member.Name}" });
            var ignored = RecordShape.For<SharedRecord>(new RecordShapeOptions { IsIgnored = member => member.Name == "Name" });

            Check(renamed.Members[0].ColumnName == "own_Id");
            Check(ignored.Members.Count == 1);
        }

        public static void MapSharedRecordsWithOwnFields()
        {
            var fields = new Fields([1, "a"]);
            var record = RecordBinder.Bind<SharedRecord, Fields>(["Id", "Name"])(fields);
            RecordWriterPlan.Create<SharedRecord, Fields>().Write(fields, new SharedRecord { Id = 2, Name = record.Name });

            Check(record is { Id: 1, Name: "a" } && fields.Values is [2, "a"]);
        }

        public static void ConvertText()
        {
            Check(ScalarConverter.Convert<Status>("Active") == Status.Active);

            var type = typeof(Status?);
            Check((Status?)ScalarConverter.Convert("Active", type) == Status.Active);
        }

        public static void SerializeMessages()
        {
            var context = new MessageContext("orders");
            var body = JsonMessageSerializer.Default.Serialize(new Order { Id = 1, Status = Status.Active }, context);

            Check(JsonMessageSerializer.Default.Deserialize<Order>(body, context) is { Id: 1, Status: Status.Active });
        }

        private static TestReadOptions Read(FakeDatabase database) => new() { Database = database, Query = "SELECT * FROM orders" };

        private static DataTable Table(params (string Name, Type Type)[] columns)
        {
            var table = new DataTable();

            foreach (var (name, type) in columns)
            {
                _ = table.Columns.Add(name, type);
            }

            return table;
        }

        private static void Check(bool condition)
        {
            if (!condition)
                throw new InvalidOperationException("The plugin got the wrong result.");
        }
    }

    public enum Status
    {
        Pending,
        Active,
    }

    public sealed class Order : SharedRecord
    {
        [Column("status")]
        public Status Status { get; set; }

        public Status? Optional { get; set; }
    }

    public sealed record Positional(int Id, Status Status);

    private sealed class OwnPolicy : ColumnNamingPolicy
    {
        public override string ConvertName(string memberName) => "own";
    }

    private sealed class Fields(object?[] values) : IFieldReader, IFieldWriter
    {
        public object?[] Values => values;

        public TValue GetValue<TValue>(int ordinal) => (TValue)values[ordinal]!;

        public void WriteValue<TValue>(int ordinal, TValue value) => values[ordinal] = value;
    }
}
