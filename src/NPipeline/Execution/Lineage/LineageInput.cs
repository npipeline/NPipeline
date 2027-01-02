using System.Runtime.CompilerServices;
using System.Threading.Channels;
using NPipeline.DataFlow;
using NPipeline.Lineage;
using NPipeline.Nodes;

namespace NPipeline.Execution.Lineage;

/// <summary>
///     An input item with the lineage it arrived with: its envelope, or the item itself when it has none.
/// </summary>
internal readonly record struct TrackedItem<T>(T Item, object? Lineage);

/// <summary>
///     Separates the items a join or aggregate reads from the lineage they carry.
/// </summary>
internal static class LineageInput
{
    public static IAsyncEnumerable<TrackedItem<T>> Read<T>(IDataStream stream, CancellationToken cancellationToken)
    {
        return stream is IAsyncEnumerable<LineagePacket<T>> packets
            ? FromPackets(packets, cancellationToken)
            : FromObjects(stream.ToAsyncEnumerable(cancellationToken), cancellationToken);

        static async IAsyncEnumerable<TrackedItem<T>> FromPackets(IAsyncEnumerable<LineagePacket<T>> packets,
            [EnumeratorCancellation] CancellationToken ct)
        {
            await foreach (var packet in packets.WithCancellation(ct).ConfigureAwait(false))
                yield return new TrackedItem<T>(packet.Data, packet);
        }

        // An input whose items are a subtype of T: a packet is not covariant in its data, so its type differs.
        static async IAsyncEnumerable<TrackedItem<T>> FromObjects(IAsyncEnumerable<object?> items, [EnumeratorCancellation] CancellationToken ct)
        {
            await foreach (var item in items.WithCancellation(ct).ConfigureAwait(false))
            {
                yield return item is ILineageEnvelope envelope
                    ? new TrackedItem<T>((T)envelope.Data!, envelope)
                    : new TrackedItem<T>((T)item!, item);
            }
        }
    }

    /// <summary>
    ///     Reads a tracked input to its end in the background, and returns its items and their lineage as two streams.
    /// </summary>
    /// <remarks>
    ///     Both are buffered without a limit, because lineage is mapped from all of a node's inputs before its first output
    ///     is emitted.
    /// </remarks>
    public static (IAsyncEnumerable<T> Items, IAsyncEnumerable<object?> Lineage) Split<T>(
        IAsyncEnumerable<TrackedItem<T>> input,
        CancellationToken cancellationToken)
    {
        var items = CreateChannel<T>();
        var lineage = CreateChannel<object?>();

        _ = PumpAsync(input, item => items.Writer.TryWrite(item), lineage.Writer, ex =>
        {
            _ = lineage.Writer.TryComplete(ex);
            _ = items.Writer.TryComplete(ex);
        }, cancellationToken);

        return (items.Reader.ReadAllAsync(cancellationToken), lineage.Reader.ReadAllAsync(cancellationToken));
    }

    /// <summary>
    ///     As <see cref="Split{T}" />, but for a join that reads its two inputs separately.
    /// </summary>
    public static (IAsyncEnumerable<TIn1> Left, IAsyncEnumerable<TIn2> Right, IAsyncEnumerable<object?> Lineage) SplitSides<TIn1, TIn2>(
        IAsyncEnumerable<TrackedItem<JoinInput<TIn1, TIn2>>> input,
        CancellationToken cancellationToken)
    {
        var left = CreateChannel<TIn1>();
        var right = CreateChannel<TIn2>();
        var lineage = CreateChannel<object?>();

        _ = PumpAsync(input, item => item.Side == JoinInputSide.Left
            ? left.Writer.TryWrite(item.Left!)
            : right.Writer.TryWrite(item.Right!), lineage.Writer, ex =>
        {
            _ = lineage.Writer.TryComplete(ex);
            _ = left.Writer.TryComplete(ex);
            _ = right.Writer.TryComplete(ex);
        }, cancellationToken);

        return (left.Reader.ReadAllAsync(cancellationToken), right.Reader.ReadAllAsync(cancellationToken),
            lineage.Reader.ReadAllAsync(cancellationToken));
    }

    private static Channel<T> CreateChannel<T>() => Channel.CreateUnbounded<T>(new UnboundedChannelOptions { SingleWriter = true, SingleReader = true });

    private static async Task PumpAsync<T>(
        IAsyncEnumerable<TrackedItem<T>> input,
        Func<T, bool> write,
        ChannelWriter<object?> lineage,
        Action<Exception?> complete,
        CancellationToken cancellationToken)
    {
        try
        {
            await foreach (var (item, context) in input.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                _ = lineage.TryWrite(context);
                _ = write(item);
            }

            complete(null);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            complete(null);
        }
        catch (Exception ex)
        {
            complete(ex);
        }
    }
}
