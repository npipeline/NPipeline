using NPipeline.Execution.Services;

namespace NPipeline.Nodes;

/// <summary>
///     An item from one of the two inputs of a join, tagged with the input it came from.
/// </summary>
/// <typeparam name="TIn1">The type of the items on the left input.</typeparam>
/// <typeparam name="TIn2">The type of the items on the right input.</typeparam>
public readonly struct JoinInput<TIn1, TIn2>
{
    private JoinInput(JoinInputSide side, TIn1? left, TIn2? right)
    {
        Side = side;
        Left = left;
        Right = right;
    }

    /// <summary>
    ///     Gets the input the item came from.
    /// </summary>
    public JoinInputSide Side { get; }

    /// <summary>
    ///     Gets the item when <see cref="Side" /> is <see cref="JoinInputSide.Left" />, and otherwise the default value.
    /// </summary>
    public TIn1? Left { get; }

    /// <summary>
    ///     Gets the item when <see cref="Side" /> is <see cref="JoinInputSide.Right" />, and otherwise the default value.
    /// </summary>
    public TIn2? Right { get; }

    internal static JoinInput<TIn1, TIn2> FromLeft(TIn1 item) => new(JoinInputSide.Left, item, default);

    internal static JoinInput<TIn1, TIn2> FromRight(TIn2 item) => new(JoinInputSide.Right, default, item);
}

/// <summary>
///     Reads the two inputs of a join together.
/// </summary>
public static class JoinInput
{
    /// <summary>
    ///     Reads two inputs concurrently and returns their items as one stream, in the order they arrive.
    /// </summary>
    /// <remarks>
    ///     Neither input can hold up the other, so this is safe when both are live. A failure on either input ends the stream.
    /// </remarks>
    /// <typeparam name="TIn1">The type of the items on the left input.</typeparam>
    /// <typeparam name="TIn2">The type of the items on the right input.</typeparam>
    /// <param name="left">The left input.</param>
    /// <param name="right">The right input.</param>
    /// <param name="capacity">The most items to buffer, or null for 1,024.</param>
    /// <param name="cancellationToken">A token that stops both reads.</param>
    /// <returns>The items of both inputs, each tagged with the input it came from.</returns>
    public static IAsyncEnumerable<JoinInput<TIn1, TIn2>> Interleave<TIn1, TIn2>(
        IAsyncEnumerable<TIn1> left,
        IAsyncEnumerable<TIn2> right,
        int? capacity = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(left);
        ArgumentNullException.ThrowIfNull(right);

        return StreamInterleaver.Interleave(
        [
            InterleavedSource<JoinInput<TIn1, TIn2>>.Create<TIn1, LeftInput<TIn1, TIn2>>(left),
            InterleavedSource<JoinInput<TIn1, TIn2>>.Create<TIn2, RightInput<TIn1, TIn2>>(right),
        ], capacity, cancellationToken);
    }

    internal readonly struct LeftInput<TIn1, TIn2> : IItemProjection<TIn1, JoinInput<TIn1, TIn2>>
    {
        public static JoinInput<TIn1, TIn2> Project(TIn1 item) => JoinInput<TIn1, TIn2>.FromLeft(item);
    }

    internal readonly struct RightInput<TIn1, TIn2> : IItemProjection<TIn2, JoinInput<TIn1, TIn2>>
    {
        public static JoinInput<TIn1, TIn2> Project(TIn2 item) => JoinInput<TIn1, TIn2>.FromRight(item);
    }
}
