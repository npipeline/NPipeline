using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Plans;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Core.Execution;

/// <summary>
///     Null items reach joins and aggregates, and null results leave them, unchanged.
/// </summary>
public sealed class NodeExecutorNullHandlingTests
{
    [Fact]
    public async Task Aggregate_OfReferenceTypes_ReceivesAndEmitsNulls() =>
        (await RunThroughAggregateAsync<string?>("value1", null, "value3")).Should().Equal("value1", null, "value3");

    [Fact]
    public async Task Aggregate_OfNullableValueTypes_ReceivesAndEmitsNulls() =>
        (await RunThroughAggregateAsync<int?>(1, null, 3)).Should().Equal(1, null, 3);

    [Fact]
    public async Task Join_ReceivesAndEmitsNullsOnBothInputs()
    {
        var sink = new CollectingSink<string?>();

        await BehaviorPipeline.RunAsync(b =>
        {
            var left = b.AddSource(() => new[] { "a", null }, "left");
            var right = b.AddSource(() => new int?[] { null, 2 }, "right");
            var join = b.AddJoin<ConcatenateJoin, string?, int?, string?>("join");
            var k = b.AddSink<CollectingSink<string?>, string?>("sink");
            _ = b.AddPreconfiguredNodeInstance(k.Id, sink);
            _ = b.Connect(left, join.Left).Connect(right, join.Right).Connect(join, k);
        });

        sink.Items.Should().Equal("a", null, null, "2");
    }

    [Fact]
    public async Task Read_AsANullableValueType_ConvertsAStreamOfTheValueType()
    {
        // IAsyncEnumerable<int> is not an IAsyncEnumerable<int?>, so this takes the converting path.
        var items = await NodeInputReader.Read<int?>(new DataStream<int>(new[] { 1, 2 }.ToAsyncEnumerable()), CancellationToken.None).ToListAsync();

        items.Should().Equal(1, 2);
    }

    [Fact]
    public async Task Read_AsObject_ConvertsAStreamOfNullableValues()
    {
        var items = await NodeInputReader.Read<object?>(new DataStream<bool?>(new bool?[] { true, null, false }.ToAsyncEnumerable()), CancellationToken.None)
            .ToListAsync();

        items.Should().Equal(true, null, false);
    }

    private static async Task<List<T>> RunThroughAggregateAsync<T>(params T[] items)
    {
        var sink = new CollectingSink<T>();

        await BehaviorPipeline.RunAsync(b =>
        {
            var source = b.AddSource(() => items, "source");
            var aggregate = b.AddAggregate<PassThroughAggregate<T>, T, int, T>("aggregate");
            var k = b.AddSink<CollectingSink<T>, T>("sink");
            _ = b.AddPreconfiguredNodeInstance(k.Id, sink);
            _ = b.Connect(source, aggregate).Connect(aggregate, k);
        });

        return [.. sink.Items];
    }

    private sealed class PassThroughAggregate<T> : IAggregateNode<T, T>
    {
        public IAsyncEnumerable<T> AggregateAsync(IAsyncEnumerable<T> input, PipelineContext context, CancellationToken cancellationToken) => input;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class ConcatenateJoin : IJoinNode<string?, int?, string?>
    {
        public async IAsyncEnumerable<string?> JoinAsync(IAsyncEnumerable<string?> left, IAsyncEnumerable<int?> right, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var item in left.WithCancellation(cancellationToken))
                yield return item;

            await foreach (var item in right.WithCancellation(cancellationToken))
                yield return item?.ToString();
        }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
