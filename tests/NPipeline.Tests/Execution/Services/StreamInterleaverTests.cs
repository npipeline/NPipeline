using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Execution.Services;

namespace NPipeline.Tests.Execution.Services;

public sealed class StreamInterleaverTests
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(30);

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(3)]
    [InlineData(64)]
    [InlineData(null)]
    public async Task EveryItemArrivesOnce_AndEachSourceKeepsItsOrder(int? capacity)
    {
        const int sources = 4, perSource = 20_000;
        var last = Enumerable.Repeat(-1, sources).ToArray();
        var count = 0;

        // Sources that complete synchronously, and ones that often don't
        var merged = StreamInterleaver.Interleave(
            [.. Enumerable.Range(0, sources).Select(s => Numbers(s, perSource, yieldEvery: s * 50))], capacity);

        await foreach (var (source, value) in merged.WithCancellation(new CancellationTokenSource(Timeout).Token))
        {
            value.Should().Be(last[source] + 1);
            last[source] = value;
            count++;
        }

        count.Should().Be(sources * perSource);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(5)]
    [InlineData(100)]
    public async Task NoMoreThanTheCapacityIsBuffered(int capacity)
    {
        var produced = 0;
        var consumed = 0;
        var mostAhead = 0;

        async IAsyncEnumerable<int> Source([EnumeratorCancellation] CancellationToken ct = default)
        {
            for (var i = 0; i < 2_000; i++)
            {
                mostAhead = Math.Max(mostAhead, Interlocked.Increment(ref produced) - Volatile.Read(ref consumed));
                yield return i;
            }

            await Task.CompletedTask;
        }

        await foreach (var _ in StreamInterleaver.Interleave([Source()], capacity).WithCancellation(new CancellationTokenSource(Timeout).Token))
        {
            Interlocked.Increment(ref consumed);

            if (consumed % 100 == 0)
                await Task.Delay(1);
        }

        // One more item is in the producer's hands, and one in the consumer's.
        mostAhead.Should().BeLessThanOrEqualTo(capacity + 2);
    }

    [Fact]
    public async Task AnItemIsDelivered_WhileItsSourceIsStillOpen()
    {
        var gate = new TaskCompletionSource();

        async IAsyncEnumerable<int> Source()
        {
            yield return 1;
            await gate.Task;
            yield return 2;
        }

        await using var merged = StreamInterleaver.Interleave([Source(), Silent<int>()], null).GetAsyncEnumerator();

        (await merged.MoveNextAsync().AsTask().WaitAsync(Timeout)).Should().BeTrue();
        merged.Current.Should().Be(1);
        gate.SetResult();
        (await merged.MoveNextAsync().AsTask().WaitAsync(Timeout)).Should().BeTrue();
        merged.Current.Should().Be(2);
    }

    [Fact]
    public async Task AFailure_SurfacesWithItsOwnException_AfterTheItemsBeforeIt_AndStopsTheOthers()
    {
        var error = new InvalidDataException("source failed");
        var items = new List<int>();

        async IAsyncEnumerable<int> Failing()
        {
            yield return 1;
            yield return 2;
            await Task.Yield();
            throw error;
        }

        var read = async () =>
        {
            await foreach (var item in StreamInterleaver.Interleave([Failing(), Silent<int>()], null))
                items.Add(item);
        };

        var thrown = await read.Should().ThrowAsync<InvalidDataException>().WaitAsync(Timeout);
        thrown.Which.Should().BeSameAs(error);
        items.Should().Equal(1, 2);
    }

    [Fact]
    public async Task Cancelling_EndsAReadThatIsWaiting()
    {
        using var cts = new CancellationTokenSource();
        await using var merged = StreamInterleaver.Interleave([Silent<int>(), Silent<int>()], null, cts.Token).GetAsyncEnumerator(CancellationToken.None);
        var next = merged.MoveNextAsync().AsTask();
        next.IsCompleted.Should().BeFalse();

        await cts.CancelAsync();

        await next.Invoking(t => t.WaitAsync(Timeout)).Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task LeavingEarly_ReleasesProducersThatWaitForSpace()
    {
        for (var run = 0; run < 200; run++)
        {
            await using var merged = StreamInterleaver.Interleave(
                [Numbers(0, int.MaxValue, 0), Numbers(1, int.MaxValue, 3), Numbers(2, int.MaxValue, 0)], 1 + run % 8).GetAsyncEnumerator();

            for (var i = 0; i < run % 20 + 1; i++)
                (await merged.MoveNextAsync()).Should().BeTrue();

            await merged.DisposeAsync().AsTask().WaitAsync(Timeout);
        }
    }

    [Fact]
    public async Task AConsumedItem_IsNotKeptAliveByTheBuffer()
    {
        async IAsyncEnumerable<object> Source([EnumeratorCancellation] CancellationToken ct = default)
        {
            for (var i = 0; i < 8; i++)
                yield return new object();

            await Task.Delay(System.Threading.Timeout.Infinite, ct);
        }

        await using var merged = StreamInterleaver.Interleave([Source()], 1024).GetAsyncEnumerator();
        var consumed = await ReadAsync(merged, 8);

        // The eighth is still the enumerator's current item.
        for (var attempt = 0; attempt < 10 && consumed.Take(7).Any(r => r.IsAlive); attempt++)
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            await Task.Delay(10);
        }

        consumed.Take(7).Should().OnlyContain(r => !r.IsAlive);

        [MethodImpl(MethodImplOptions.NoInlining)]
        static async Task<List<WeakReference>> ReadAsync(IAsyncEnumerator<object> items, int count)
        {
            var references = new List<WeakReference>();

            for (var i = 0; i < count; i++)
            {
                _ = await items.MoveNextAsync();
                references.Add(new WeakReference(items.Current));
            }

            return references;
        }
    }

    private static async IAsyncEnumerable<(int Source, int Value)> Numbers(int source, int count, int yieldEvery,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        for (var i = 0; i < count; i++)
        {
            ct.ThrowIfCancellationRequested();

            if (yieldEvery > 0 && i % yieldEvery == 0)
                await Task.Yield();

            yield return (source, i);
        }
    }

    private static async IAsyncEnumerable<T> Silent<T>([EnumeratorCancellation] CancellationToken ct = default)
    {
        await Task.Delay(System.Threading.Timeout.Infinite, ct);
        yield break;
    }
}
