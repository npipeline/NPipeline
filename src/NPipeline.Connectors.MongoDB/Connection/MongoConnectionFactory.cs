using MongoDB.Driver;
using NPipeline.Connectors.MongoDB.Configuration;

namespace NPipeline.Connectors.MongoDB.Connection;

/// <summary>
///     Factory for creating configured <see cref="IMongoClient" /> instances.
/// </summary>
public static class MongoConnectionFactory
{
    /// <summary>
    ///     Creates a new <see cref="IMongoClient" /> with the specified connection string and configuration.
    /// </summary>
    /// <param name="connectionString">The MongoDB connection string.</param>
    /// <param name="configuration">Optional MongoDB configuration for client settings.</param>
    /// <returns>A configured <see cref="IMongoClient" /> instance.</returns>
    public static IMongoClient CreateClient(string connectionString, MongoConfiguration? configuration = null)
    {
        ArgumentNullException.ThrowIfNull(connectionString);

        var settings = MongoClientSettings.FromConnectionString(connectionString);
        ApplyConfiguration(settings, configuration);

        return new MongoClient(settings);
    }

    /// <summary>
    ///     Creates a new <see cref="IMongoClient" /> with the specified settings.
    /// </summary>
    /// <param name="settings">The MongoDB client settings.</param>
    /// <returns>A configured <see cref="IMongoClient" /> instance.</returns>
    public static IMongoClient CreateClient(MongoClientSettings settings)
    {
        ArgumentNullException.ThrowIfNull(settings);

        return new MongoClient(settings);
    }

    /// <summary>
    ///     Creates <see cref="MongoClientSettings" /> from a connection string with optional configuration.
    /// </summary>
    /// <param name="connectionString">The MongoDB connection string.</param>
    /// <param name="configuration">Optional MongoDB configuration for client settings.</param>
    /// <returns>Configured <see cref="MongoClientSettings" />.</returns>
    public static MongoClientSettings CreateSettings(string connectionString, MongoConfiguration? configuration = null)
    {
        ArgumentNullException.ThrowIfNull(connectionString);

        var settings = MongoClientSettings.FromConnectionString(connectionString);
        ApplyConfiguration(settings, configuration);

        return settings;
    }

    /// <summary>
    ///     Creates the settings of a client that a node creates for itself from a connection string.
    /// </summary>
    /// <remarks>
    ///     Unlike a pooled client, it takes the command timeout only if one was set. The default would otherwise replace
    ///     the timeouts in the connection string, and limit to 30 seconds a large batch that the driver lets run.
    /// </remarks>
    /// <param name="connectionString">The MongoDB connection string.</param>
    /// <param name="configuration">The node's configuration.</param>
    /// <returns>The client settings.</returns>
    internal static MongoClientSettings CreateNodeSettings(string connectionString, MongoConfiguration configuration)
    {
        var settings = MongoClientSettings.FromConnectionString(connectionString);
        ApplyTimeout(settings, configuration.ExplicitCommandTimeoutSeconds);

        return settings;
    }

    /// <summary>
    ///     Converts a read preference mode to the driver's read preference.
    /// </summary>
    /// <param name="mode">The read preference mode.</param>
    /// <returns>The read preference.</returns>
    internal static ReadPreference ToReadPreference(ReadPreferenceMode mode) =>
        mode switch
        {
            ReadPreferenceMode.Primary => ReadPreference.Primary,
            ReadPreferenceMode.PrimaryPreferred => ReadPreference.PrimaryPreferred,
            ReadPreferenceMode.Secondary => ReadPreference.Secondary,
            ReadPreferenceMode.SecondaryPreferred => ReadPreference.SecondaryPreferred,
            ReadPreferenceMode.Nearest => ReadPreference.Nearest,
            _ => ReadPreference.Primary,
        };

    private static void ApplyConfiguration(MongoClientSettings settings, MongoConfiguration? configuration)
    {
        if (configuration == null)
            return;

        ApplyTimeout(settings, configuration.CommandTimeoutSeconds);

        if (configuration.ReadPreference.HasValue)
            settings.ReadPreference = ToReadPreference(configuration.ReadPreference.Value);
    }

    private static void ApplyTimeout(MongoClientSettings settings, int? seconds)
    {
        if (seconds is not > 0)
            return;

        var timeout = TimeSpan.FromSeconds(seconds.Value);
        settings.ServerSelectionTimeout = timeout;
        settings.ConnectTimeout = timeout;
        settings.SocketTimeout = timeout;
    }
}
