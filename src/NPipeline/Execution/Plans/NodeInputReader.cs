using System.Runtime.CompilerServices;
using NPipeline.DataFlow;

namespace NPipeline.Execution.Plans;

/// <summary>
///     Reads an upstream stream as the item type a join or aggregate declares.
/// </summary>
internal static class NodeInputReader
{
    public static IAsyncEnumerable<T> Read<T>(IDataStream stream, CancellationToken cancellationToken)
    {
        return stream as IAsyncEnumerable<T> ?? Cast(stream.ToAsyncEnumerable(cancellationToken), cancellationToken);

        // Value types are not covariant, so a stream of int is not a stream of object or of int?.
        static async IAsyncEnumerable<T> Cast(IAsyncEnumerable<object?> items, [EnumeratorCancellation] CancellationToken ct)
        {
            await foreach (var item in items.WithCancellation(ct).ConfigureAwait(false))
                yield return (T)item!;
        }
    }
}
