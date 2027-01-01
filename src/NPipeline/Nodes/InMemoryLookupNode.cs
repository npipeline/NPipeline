using NPipeline.Pipeline;

// ReSharper disable once CheckNamespace
namespace NPipeline.Nodes;

/// <summary>
///     A generic, reusable transform node that performs a lookup against an in-memory dictionary.
///     This node is designed to be configured and registered via the `PipelineBuilderLookupExtensions.AddInMemoryLookup` method.
/// </summary>
/// <remarks>
///     Not a <see cref="LookupNode{TIn,TKey,TValue,TOut}" />: that reports a missing key as null, which a value type cannot
///     express.
/// </remarks>
internal sealed class InMemoryLookupNode<TIn, TKey, TValue, TOut>(InMemoryLookupNode<TIn, TKey, TValue, TOut>.Configuration configuration)
    : TransformNode<TIn, TOut>
    where TKey : notnull
{
    public override ValueTask<TOut> TransformAsync(TIn item, PipelineContext context, CancellationToken cancellationToken)
    {
        var found = configuration.Data.TryGetValue(configuration.KeyExtractor(item), out var value);
        return ValueTask.FromResult(configuration.OutputCreator(item, found, value));
    }

    // Configuration record to hold the data and logic for the lookup.
    internal sealed record Configuration(
        IReadOnlyDictionary<TKey, TValue> Data,
        Func<TIn, TKey> KeyExtractor,
        Func<TIn, bool, TValue?, TOut> OutputCreator
    );
}
