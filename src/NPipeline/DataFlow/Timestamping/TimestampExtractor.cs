namespace NPipeline.DataFlow.Timestamping;

/// <summary>
///     Represents a function that can extract a timestamp from a data item.
///     It takes precedence over <see cref="ITimestamped" />, so an item can be windowed by a time other than its own timestamp.
/// </summary>
/// <typeparam name="T">The type of the data item.</typeparam>
/// <param name="item">The data item to extract the timestamp from.</param>
/// <returns>The extracted timestamp.</returns>
public delegate DateTimeOffset TimestampExtractor<in T>(T item);
