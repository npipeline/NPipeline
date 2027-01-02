using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using NPipeline.DataFlow.Timestamping;
using NPipeline.DataFlow.Windowing;
using NPipeline.Execution.Lineage;
using NPipeline.Nodes.Internal;
using NPipeline.Pipeline;
using NPipeline.Utils;

namespace NPipeline.Nodes;

/// <summary>
///     An abstract base class for creating a node that performs a keyed join on two input streams
///     within specific time windows. Within each window, every item is paired with every item on the other input
///     that shares its key.
/// </summary>
/// <remarks>
///     <para>
///         Windows are assigned in event time and closed by a watermark computed from the same timestamps, one per
///         input: the join's watermark advances only when both inputs have produced an item, and follows the slower
///         input. An input that never produces holds all state until the end of the stream.
///     </para>
///     <para>
///         This node is stateful: items are held in memory until the watermark passes the end of their window. When a
///         window expires, outer joins emit the items in that window that never matched. Items that arrive after
///         their window has been emitted are dropped and counted in <see cref="LateItemsDropped" />, except that an
///         outer join emits them at once as unmatched when their side is preserved.
///     </para>
///     <para>
///         Windows are evaluated independently: an item that lives in several sliding windows participates in each of
///         them, so a pair is emitted once per shared window and an item can be emitted as unmatched from one window
///         even though it matched in another (per-window semantics, as in Flink).
///     </para>
/// </remarks>
/// <typeparam name="TKey">The type of the key used for joining. Must be not-null.</typeparam>
/// <typeparam name="TIn1">The type of the data from the first input stream.</typeparam>
/// <typeparam name="TIn2">The type of the data from the second input stream.</typeparam>
/// <typeparam name="TOut">The type of the output data after the join.</typeparam>
public abstract class TimeWindowedJoinNode<TKey, TIn1, TIn2, TOut> : BaseJoinNode<TKey, TIn1, TIn2, TOut>, ILineageMergeNode where TKey : notnull
{
    private readonly TimeSpan _maxOutOfOrderness;
    private readonly TimestampExtractor<TIn1>? _timestampExtractor1;
    private readonly TimestampExtractor<TIn2>? _timestampExtractor2;
    private readonly WindowAssigner _windowAssigner;
    private long _lateItemsDropped;
    private long _maxWaitingItems1;
    private long _maxWaitingItems2;
    private int _waitingItems1;
    private int _waitingItems2;

    /// <summary>
    ///     Initializes a new instance of <see cref="TimeWindowedJoinNode{TKey, TIn1, TIn2, TOut}" /> class.
    /// </summary>
    /// <param name="windowAssigner">The window assigner strategy to use.</param>
    /// <param name="timestampExtractor1">Optional timestamp extractor for first input type.</param>
    /// <param name="timestampExtractor2">Optional timestamp extractor for second input type.</param>
    /// <param name="maxOutOfOrderness">
    ///     The maximum allowed lateness for out-of-order events. Events arriving later than this relative to current watermark may be
    ///     treated as late. The watermark is re-evaluated on every item.
    /// </param>
    protected TimeWindowedJoinNode(
        WindowAssigner windowAssigner,
        TimestampExtractor<TIn1>? timestampExtractor1 = null,
        TimestampExtractor<TIn2>? timestampExtractor2 = null,
        TimeSpan? maxOutOfOrderness = null)
    {
        ArgumentNullException.ThrowIfNull(windowAssigner);
        _windowAssigner = windowAssigner;
        _timestampExtractor1 = timestampExtractor1;
        _timestampExtractor2 = timestampExtractor2;
        _maxOutOfOrderness = maxOutOfOrderness ?? TimeSpan.FromMinutes(5);

        // A negative lateness would push the watermark ahead of the data and close windows before their items arrive.
        ArgumentOutOfRangeException.ThrowIfLessThan(_maxOutOfOrderness, TimeSpan.Zero, nameof(maxOutOfOrderness));
        JoinType = JoinType.Inner; // Time-windowed joins typically use inner join semantics
    }

    /// <summary>
    ///     Gets or sets the type of join to perform. Defaults to <see cref="JoinType.Inner" />.
    /// </summary>
    public JoinType JoinType { get; set; }

    /// <summary>
    ///     Gets the number of items dropped because every window they belong to had already been emitted when they
    ///     arrived. An item that still lands in an open window, or that an outer join emits at once as unmatched, is not
    ///     counted.
    /// </summary>
    public long LateItemsDropped => Interlocked.Read(ref _lateItemsDropped);

    /// <inheritdoc />
    protected override IAsyncEnumerable<TOut> ExecuteJoinAsync(IAsyncEnumerable<JoinInput<TIn1, TIn2>> input, PipelineContext context,
        CancellationToken cancellationToken) =>
        MergeLineage.For(this, context) is { } lineage
            ? ExecuteAsync<TrackedJoinItem<TIn1>, TrackedJoinItem<TIn2>>(input, lineage, cancellationToken)
            : ExecuteAsync<UntrackedJoinItem<TIn1>, UntrackedJoinItem<TIn2>>(input, null, cancellationToken);

    // A subclass that joins in its own way, or changes the outputs of this one, yields outputs that are not reported.
    bool ILineageMergeNode.ReportsLineage =>
        ((Func<IAsyncEnumerable<JoinInput<TIn1, TIn2>>, PipelineContext, CancellationToken, IAsyncEnumerable<TOut>>)ExecuteJoinAsync).Method.DeclaringType
        == typeof(TimeWindowedJoinNode<TKey, TIn1, TIn2, TOut>);

    private async IAsyncEnumerable<TOut> ExecuteAsync<TLeft, TRight>(IAsyncEnumerable<JoinInput<TIn1, TIn2>> input, MergeLineage? lineage,
        [EnumeratorCancellation] CancellationToken cancellationToken)
        where TLeft : struct, IJoinItem<TIn1, TLeft>
        where TRight : struct, IJoinItem<TIn2, TRight>
    {
        // All state is local to one execution, so a node retry or a second run starts clean.
        var windows = new Dictionary<IWindow, WindowState<TLeft, TRight>>();
        var expiry = new PriorityQueue<IWindow, DateTimeOffset>();

        // Per-input watermark state: the join's watermark follows the slower input, and stays at MinValue
        // until both inputs have produced an item.
        var maxTs1 = DateTimeOffset.MinValue;
        var maxTs2 = DateTimeOffset.MinValue;
        var sawLeft = false;
        var sawRight = false;
        var watermark = DateTimeOffset.MinValue;
        Volatile.Write(ref _waitingItems1, 0);
        Volatile.Write(ref _waitingItems2, 0);

        var emitUnmatchedLeft = JoinType is JoinType.LeftOuter or JoinType.FullOuter;
        var emitUnmatchedRight = JoinType is JoinType.RightOuter or JoinType.FullOuter;

        var (getKey1, getKey2) = GetKeySelectors();

        // Reused for tumbling windows, where each item lands in exactly one window, so no per-item array is allocated.
        var singleWindow = new IWindow[1];

        try
        {
            await foreach (var item in input.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                if (item.Side == JoinInputSide.Left)
                {
                    if (item.Left is not { } item1)
                    {
                        lineage?.ReportEnd(lineage.Current);
                        continue;
                    }

                    var timestamp1 = TimestampUtils.ResolveEventTime(item1, _timestampExtractor1);
                    sawLeft = true;
                    if (timestamp1 > maxTs1)
                        maxTs1 = timestamp1;

                    var key1 = getKey1(item1);

                    // Null keys never match. An outer join emits the row at once when its side is preserved.
                    if (key1 is null)
                    {
                        if (emitUnmatchedLeft)
                        {
                            lineage?.ReportOutput(lineage.Current);
                            yield return CreateOutputFromLeft(item1);
                        }
                        else
                            lineage?.ReportEnd(lineage.Current);
                    }
                    else
                    {
                        var assigned1 = WindowsFor(item1, timestamp1, _timestampExtractor1, singleWindow);

                        var landedInLiveWindow = false;

                        for (var w = 0; w < assigned1.Count; w++)
                        {
                            var window = assigned1[w];

                            // Late: the window was already emitted. Pairing with a recreated window would emit a
                            // second partial result, so the item is dropped (or emitted at once when preserved).
                            if (window.End <= watermark)
                                continue;

                            landedInLiveWindow = true;

                            var state = GetOrAddWindow(windows, expiry, window);
                            var matched = false;

                            if (state.Right.TryMatch(key1, out var matches))
                            {
                                matched = true;

                                for (var i = 0; i < matches.Count; i++)
                                {
                                    lineage?.ReportOutput(lineage.Current, matches[i].Source);
                                    yield return CreateOutput(item1, matches[i].Item);
                                }
                            }

                            state.Left.Add(key1, TLeft.Create(item1, lineage), matched);

                            if (lineage is not null)
                                lineage.Current.OpenWindows++;

                            TrackMax(ref _maxWaitingItems1, Interlocked.Increment(ref _waitingItems1));
                        }

                        // An item that lands in no live window is emitted at once as unmatched when its side is
                        // preserved by the join type, and dropped otherwise.
                        if (!landedInLiveWindow)
                        {
                            if (emitUnmatchedLeft)
                            {
                                lineage?.ReportOutput(lineage.Current);
                                yield return CreateOutputFromLeft(item1);
                            }
                            else
                            {
                                _ = Interlocked.Increment(ref _lateItemsDropped);
                                lineage?.ReportEnd(lineage.Current);
                            }
                        }
                    }
                }
                else
                {
                    if (item.Right is not { } item2)
                    {
                        lineage?.ReportEnd(lineage.Current);
                        continue;
                    }

                    var timestamp2 = TimestampUtils.ResolveEventTime(item2, _timestampExtractor2);
                    sawRight = true;
                    if (timestamp2 > maxTs2)
                        maxTs2 = timestamp2;

                    var key2 = getKey2(item2);

                    if (key2 is null)
                    {
                        if (emitUnmatchedRight)
                        {
                            lineage?.ReportOutput(lineage.Current);
                            yield return CreateOutputFromRight(item2);
                        }
                        else
                            lineage?.ReportEnd(lineage.Current);
                    }
                    else
                    {
                        var assigned2 = WindowsFor(item2, timestamp2, _timestampExtractor2, singleWindow);

                        var landedInLiveWindow = false;

                        for (var w = 0; w < assigned2.Count; w++)
                        {
                            var window = assigned2[w];

                            if (window.End <= watermark)
                                continue;

                            landedInLiveWindow = true;

                            var state = GetOrAddWindow(windows, expiry, window);
                            var matched = false;

                            if (state.Left.TryMatch(key2, out var matches))
                            {
                                matched = true;

                                for (var i = 0; i < matches.Count; i++)
                                {
                                    lineage?.ReportOutput(lineage.Current, matches[i].Source);
                                    yield return CreateOutput(matches[i].Item, item2);
                                }
                            }

                            state.Right.Add(key2, TRight.Create(item2, lineage), matched);

                            if (lineage is not null)
                                lineage.Current.OpenWindows++;

                            TrackMax(ref _maxWaitingItems2, Interlocked.Increment(ref _waitingItems2));
                        }

                        if (!landedInLiveWindow)
                        {
                            if (emitUnmatchedRight)
                            {
                                lineage?.ReportOutput(lineage.Current);
                                yield return CreateOutputFromRight(item2);
                            }
                            else
                            {
                                _ = Interlocked.Increment(ref _lateItemsDropped);
                                lineage?.ReportEnd(lineage.Current);
                            }
                        }
                    }
                }
                // The watermark is re-evaluated on every item: the check is a subtraction, a comparison and a queue
                // peek, so throttling it on the wall clock saved nothing and held every window of a fast replay.
                var candidate = sawLeft && sawRight
                    ? TimestampUtils.SafeSubtract(maxTs1 <= maxTs2 ? maxTs1 : maxTs2, _maxOutOfOrderness)
                    : DateTimeOffset.MinValue;
                if (candidate <= watermark)
                    continue;

                watermark = candidate;

                // Release state for windows that have passed, emitting their unmatched items for outer joins
                while (expiry.TryPeek(out var window, out var windowEnd) && windowEnd <= watermark)
                {
                    _ = expiry.Dequeue();
                    if (!windows.Remove(window, out var state))
                        continue;

                    Interlocked.Add(ref _waitingItems1, -state.Left.Count);
                    Interlocked.Add(ref _waitingItems2, -state.Right.Count);

                    if (emitUnmatchedLeft)
                    {
                        foreach (var unmatchedLeft in state.Left.Unmatched())
                        {
                            lineage?.ReportOutput(unmatchedLeft.Source);
                            yield return CreateOutputFromLeft(unmatchedLeft.Item);
                        }
                    }
                    else if (lineage is not null)
                        EndUnmatched<TIn1, TLeft>(state.Left, lineage);

                    if (emitUnmatchedRight)
                    {
                        foreach (var unmatchedRight in state.Right.Unmatched())
                        {
                            lineage?.ReportOutput(unmatchedRight.Source);
                            yield return CreateOutputFromRight(unmatchedRight.Item);
                        }
                    }
                    else if (lineage is not null)
                        EndUnmatched<TIn2, TRight>(state.Right, lineage);
                }
            }

            // End of stream: emit the remaining windows' unmatched items in window order, as a watermark would have.
            // The state is then released.
            if (emitUnmatchedLeft || emitUnmatchedRight || lineage is not null)
            {
                while (expiry.TryDequeue(out var window, out _))
                {
                    if (!windows.Remove(window, out var state))
                        continue;

                    if (emitUnmatchedLeft)
                    {
                        foreach (var unmatchedLeft in state.Left.Unmatched())
                        {
                            lineage?.ReportOutput(unmatchedLeft.Source);
                            yield return CreateOutputFromLeft(unmatchedLeft.Item);
                        }
                    }
                    else if (lineage is not null)
                        EndUnmatched<TIn1, TLeft>(state.Left, lineage);

                    if (emitUnmatchedRight)
                    {
                        foreach (var unmatchedRight in state.Right.Unmatched())
                        {
                            lineage?.ReportOutput(unmatchedRight.Source);
                            yield return CreateOutputFromRight(unmatchedRight.Item);
                        }
                    }
                    else if (lineage is not null)
                        EndUnmatched<TIn2, TRight>(state.Right, lineage);
                }
            }
        }
        finally
        {
            // The state is released, however the execution ended; the waiting counts describe live state only.
            windows.Clear();
            Volatile.Write(ref _waitingItems1, 0);
            Volatile.Write(ref _waitingItems2, 0);
        }
    }

    /// <summary>
    ///     The windows an item belongs to. A single window is returned through <paramref name="singleWindow" />, which the
    ///     caller must finish with before the next call.
    /// </summary>
    private IReadOnlyList<IWindow> WindowsFor<T>(T item, DateTimeOffset timestamp, TimestampExtractor<T>? extractor, IWindow[] singleWindow)
    {
        // Tumbling windows partition time, so the last single window, when it contains the timestamp, is the item's
        // window: consecutive items usually share one, and no new window object is needed.
        if (singleWindow[0] is TimeWindow last && last.Contains(timestamp))
            return singleWindow;

        if (_windowAssigner.TryGetSingleWindow(timestamp, out var window))
        {
            singleWindow[0] = window;
            return singleWindow;
        }

        var assigned = _windowAssigner.AssignWindows(item, timestamp, extractor);
        return assigned as IReadOnlyList<IWindow> ?? [.. assigned];
    }

    /// <summary>
    ///     Ends the lineage of the items a closing window held unmatched, except those another window still holds.
    /// </summary>
    private static void EndUnmatched<T, TItem>(JoinSide<TKey, TItem> side, MergeLineage lineage) where TItem : struct, IJoinItem<T, TItem>
    {
        foreach (var item in side.Unmatched())
        {
            if (--item.Source.OpenWindows == 0)
                lineage.ReportEnd(item.Source);
        }
    }

    private static WindowState<TLeft, TRight> GetOrAddWindow<TLeft, TRight>(Dictionary<IWindow, WindowState<TLeft, TRight>> windows,
        PriorityQueue<IWindow, DateTimeOffset> expiry, IWindow window)
    {
        ref var state = ref CollectionsMarshal.GetValueRefOrAddDefault(windows, window, out var exists);

        if (!exists)
        {
            state = new WindowState<TLeft, TRight>();
            expiry.Enqueue(window, window.End);
        }

        return state!;
    }

    private static void TrackMax(ref long max, int currentCount)
    {
        if (currentCount > Interlocked.Read(ref max))
            Interlocked.Exchange(ref max, currentCount);
    }

    /// <summary>
    ///     Gets metrics about the node's current state.
    /// </summary>
    /// <returns>A tuple containing the number of waiting items in each stream and maximum counts observed.</returns>
    public (int WaitingList1Count, int WaitingList2Count, long MaxWaitingList1, long MaxWaitingList2) GetStateMetrics() => (Volatile.Read(ref _waitingItems1),
        Volatile.Read(ref _waitingItems2), Interlocked.Read(ref _maxWaitingItems1), Interlocked.Read(ref _maxWaitingItems2));

    /// <summary>
    ///     The retained items for one window, split by input.
    /// </summary>
    private sealed class WindowState<TLeft, TRight>
    {
        public JoinSide<TKey, TLeft> Left { get; } = new();

        public JoinSide<TKey, TRight> Right { get; } = new();
    }
}