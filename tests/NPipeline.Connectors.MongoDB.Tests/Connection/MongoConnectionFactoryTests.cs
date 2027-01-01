using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;
using NPipeline.Connectors.MongoDB.Connection;

namespace NPipeline.Connectors.MongoDB.Tests.Connection;

public sealed class MongoConnectionFactoryTests
{
    private const string WithTimeouts =
        "mongodb://localhost:27017/?socketTimeoutMS=120000&connectTimeoutMS=5000&serverSelectionTimeoutMS=7000";

    [Fact]
    public void CreateNodeSettings_WithTheDefaultTimeout_KeepsTheConnectionStringsTimeouts()
    {
        var settings = MongoConnectionFactory.CreateNodeSettings(WithTimeouts, new MongoConfiguration());

        settings.SocketTimeout.Should().Be(TimeSpan.FromSeconds(120));
        settings.ConnectTimeout.Should().Be(TimeSpan.FromSeconds(5));
        settings.ServerSelectionTimeout.Should().Be(TimeSpan.FromSeconds(7));
    }

    [Fact]
    public void CreateNodeSettings_WithTheDefaultTimeout_DoesNotLimitHowLongAWriteTakes()
    {
        const string plain = "mongodb://localhost:27017";

        MongoConnectionFactory.CreateNodeSettings(plain, new MongoConfiguration())
            .SocketTimeout.Should().Be(MongoClientSettings.FromConnectionString(plain).SocketTimeout);
    }

    [Theory]
    [InlineData(45)]
    [InlineData(30)] // the default value, but set on purpose
    public void CreateNodeSettings_WithATimeoutThatWasSet_AppliesIt(int seconds)
    {
        var settings = MongoConnectionFactory.CreateNodeSettings(
            WithTimeouts, new MongoConfiguration { CommandTimeoutSeconds = seconds });

        settings.SocketTimeout.Should().Be(TimeSpan.FromSeconds(seconds));
        settings.ConnectTimeout.Should().Be(TimeSpan.FromSeconds(seconds));
        settings.ServerSelectionTimeout.Should().Be(TimeSpan.FromSeconds(seconds));
    }

    [Fact]
    public void CreateSettings_ForAPooledClient_AppliesTheDefaultTimeoutAndReadPreference()
    {
        var settings = MongoConnectionFactory.CreateSettings(
            "mongodb://localhost:27017", new MongoConfiguration { ReadPreference = ReadPreferenceMode.Nearest });

        settings.SocketTimeout.Should().Be(TimeSpan.FromSeconds(30));
        settings.ReadPreference.Should().Be(ReadPreference.Nearest);
    }
}
