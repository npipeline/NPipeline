using NPipeline.Connectors.Configuration;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Nodes;
using NPipeline.StorageProviders.Models;

namespace NPipeline.Connectors.MongoDB.Tests.Configuration;

/// <summary>
///     A checkpoint setting that can't be honoured fails when the source is created, rather than being ignored.
/// </summary>
public sealed class MongoCheckpointConfigurationTests
{
    private const string Uri = "mongodb://localhost:27017/db/items";

    public static TheoryData<bool> BothConstructors => [true, false];

    [Theory]
    [MemberData(nameof(BothConstructors))]
    public void Offset_NeedsNoStorage_BecauseItDefaultsToTheSourceDatabase(bool fromUri)
    {
        var create = Create(fromUri, c =>
        {
            c.CheckpointStrategy = CheckpointStrategy.Offset;
            c.CheckpointOffsetField = "seq";
        });

        create.Should().NotThrow();
    }

    [Theory]
    [InlineData(CheckpointStrategy.Cursor, true)]
    [InlineData(CheckpointStrategy.Cursor, false)]
    [InlineData(CheckpointStrategy.CDC, true)]
    [InlineData(CheckpointStrategy.CDC, false)]
    public void UnsupportedStrategies_Fail(CheckpointStrategy strategy, bool fromUri)
    {
        var create = Create(fromUri, c =>
        {
            c.CheckpointStrategy = strategy;
            c.CheckpointFilePath = "checkpoints";
        });

        create.Should().Throw<NotSupportedException>().WithMessage($"*{strategy}*");
    }

    [Theory]
    [MemberData(nameof(BothConstructors))]
    public void Offset_WithoutAField_Fails(bool fromUri)
    {
        var create = Create(fromUri, c => c.CheckpointStrategy = CheckpointStrategy.Offset);

        create.Should().Throw<ArgumentException>().WithMessage("*CheckpointOffsetField*");
    }

    [Theory]
    [InlineData(true, null)]
    [InlineData(false, null)]
    [InlineData(false, "")]
    [InlineData(false, "seq,")]
    public void KeyBased_WithoutFields_Fails(bool fromUri, string? fields)
    {
        var create = Create(fromUri, c =>
        {
            c.CheckpointStrategy = CheckpointStrategy.KeyBased;
            c.CheckpointKeyFields = fields?.Split(',');
        });

        create.Should().Throw<ArgumentException>().WithMessage("*CheckpointKeyFields*");
    }

    [Theory]
    [InlineData("")]
    [InlineData("items")]
    public void CheckpointCollectionName_ThatCannotHoldCheckpoints_Fails(string name)
    {
        var create = Create(false, c =>
        {
            c.CheckpointStrategy = CheckpointStrategy.Offset;
            c.CheckpointOffsetField = "seq";
            c.CheckpointCollectionName = name;
        });

        create.Should().Throw<ArgumentException>().WithMessage("*CheckpointCollectionName*");
    }

    [Theory]
    [MemberData(nameof(BothConstructors))]
    public void ExactlyOnce_Fails(bool fromUri)
    {
        var create = Create(fromUri, c =>
        {
            c.DeliverySemantic = DeliverySemantic.ExactlyOnce;
            c.CheckpointStrategy = CheckpointStrategy.InMemory;
        });

        create.Should().Throw<NotSupportedException>().WithMessage("*ExactlyOnce*");
    }

    [Theory]
    [MemberData(nameof(BothConstructors))]
    public void AtMostOnce_WithoutACheckpointStrategy_Fails(bool fromUri)
    {
        var create = Create(fromUri, c => c.DeliverySemantic = DeliverySemantic.AtMostOnce);

        create.Should().Throw<ArgumentException>().WithMessage("*AtMostOnce*CheckpointStrategy*");
    }

    [Fact]
    public void DeliverySemantic_DoesNotStopASinkThatSharesTheConfiguration()
    {
        var create = () => new MongoSinkNode<Item>(
            StorageUri.Parse(Uri),
            new MongoConfiguration { DeliverySemantic = DeliverySemantic.ExactlyOnce });

        create.Should().NotThrow();
    }

    private static Action Create(bool fromUri, Action<MongoConfiguration> configure)
    {
        var configuration = new MongoConfiguration { DatabaseName = "db", CollectionName = "items" };
        configure(configuration);

        return () => _ = fromUri
            ? new MongoSourceNode<Item>(StorageUri.Parse(Uri), configuration)
            : new MongoSourceNode<Item>("mongodb://localhost:27017", configuration);
    }

    private sealed class Item
    {
        public int Id { get; set; }
    }
}
