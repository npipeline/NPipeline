using System.Data;
using AwesomeAssertions;
using FakeItEasy;
using NPipeline.Connectors.Checkpointing;
using NPipeline.Connectors.Configuration;
using NPipeline.Connectors.Tests.Checkpointing;
using NPipeline.ErrorHandling;
using Xunit;

namespace NPipeline.Connectors.Tests.Sql;

/// <summary>
///     A checkpoint moves only past rows that the run has dealt with. It used to follow what the source had handed on, so a
///     failed run skipped the rows that a sink still held.
/// </summary>
public sealed class SqlSourceCheckpointTests : IDisposable
{
    private const string NodeId = "rows";

    private readonly FakeDatabase _database = new();
    private readonly InMemoryCheckpointStorage _storage = new();

    public SqlSourceCheckpointTests()
    {
        _database.QueryResult = new DataTable();
        _ = _database.QueryResult.Columns.Add("Id", typeof(int));
        AddRows(1, 30);
    }

    public void Dispose() => _storage.Dispose();

    private static string CurrentKey => typeof(TestSource<Row>).ToString();

    private static string VersionedKey => typeof(TestSource<Row>).FullName!;

    [Fact]
    public async Task After_a_transform_fails_the_next_run_reads_the_rows_the_sink_still_held()
    {
        var pipeline = Pipeline();
        pipeline.FailTransformAt = 16;

        (await pipeline.RunAsync(Source())).Should().BeFalse();
        pipeline.Written.Should().Equal(Enumerable.Range(1, 10));

        pipeline.FailTransformAt = null;
        (await pipeline.RunAsync(Source())).Should().BeTrue();
        pipeline.Written.Should().Contain(Enumerable.Range(1, 30));
    }

    [Fact]
    public async Task After_the_sinks_last_write_fails_the_next_run_reads_those_rows()
    {
        // The source has reached the end of its query by then, which used to save the checkpoint.
        AddRows(31, 5);
        var pipeline = Pipeline();
        pipeline.FailLastWrite = true;

        (await pipeline.RunAsync(Source())).Should().BeFalse();
        pipeline.FailLastWrite = false;
        (await pipeline.RunAsync(Source())).Should().BeTrue();

        pipeline.Written.Should().Contain(Enumerable.Range(1, 35));
    }

    [Fact]
    public async Task After_a_cancelled_run_the_next_run_reads_the_rows_the_sink_still_held()
    {
        var pipeline = Pipeline();
        pipeline.CancelAt = 16;

        (await pipeline.RunAsync(Source())).Should().BeFalse();
        pipeline.CancelAt = null;
        (await pipeline.RunAsync(Source())).Should().BeTrue();

        pipeline.Written.Should().Contain(Enumerable.Range(1, 30));
    }

    [Fact]
    public async Task After_a_successful_run_the_next_run_reads_only_what_is_new()
    {
        var pipeline = Pipeline();
        (await pipeline.RunAsync(Source())).Should().BeTrue();
        AddRows(31, 5);

        (await pipeline.RunAsync(Source())).Should().BeTrue();

        pipeline.Written.Should().Equal(Enumerable.Range(1, 35));
    }

    [Fact]
    public async Task Saving_while_reading_resumes_a_failed_run_from_its_last_interval()
    {
        var pipeline = Pipeline();
        pipeline.FailTransformAt = 18;

        (await pipeline.RunAsync(Source(WhileReading))).Should().BeFalse();
        (await SavedOffsetAsync()).Should().Be(15);

        pipeline.FailTransformAt = null;
        pipeline.Written.Clear();
        (await pipeline.RunAsync(Source(WhileReading))).Should().BeTrue();
        pipeline.Written.Should().Equal(Enumerable.Range(16, 15));
        (await SavedOffsetAsync()).Should().Be(30);
    }

    [Fact]
    public async Task Saving_while_reading_can_go_by_time()
    {
        var pipeline = Pipeline();
        pipeline.FailTransformAt = 18;

        _ = await pipeline.RunAsync(Source(o => o with
        {
            CheckpointSaving = CheckpointSaving.WhileReading,
            CheckpointInterval = new CheckpointIntervalConfiguration { RowCountInterval = 0, TimeInterval = TimeSpan.FromTicks(1) },
        }));

        (await SavedOffsetAsync()).Should().Be(17);
    }

    [Fact]
    public async Task A_sink_that_stops_early_leaves_the_checkpoint_unless_it_is_saved_while_reading()
    {
        var pipeline = Pipeline();
        pipeline.StopAfter = 8;

        (await pipeline.RunAsync(Source())).Should().BeTrue();
        (await SavedOffsetAsync()).Should().BeNull();

        // Seven, because the source isn't asked for a ninth row, so it can't tell that the eighth one was dealt with.
        (await pipeline.RunAsync(Source(WhileReading))).Should().BeTrue();
        (await SavedOffsetAsync()).Should().Be(7);
    }

    [Fact]
    public async Task A_checkpoint_that_cannot_be_saved_fails_the_run()
    {
        var storage = A.Fake<ICheckpointStorage>();
        A.CallTo(() => storage.LoadAsync(A<string>._, A<string>._, A<CancellationToken>._)).Returns(Task.FromResult<Checkpoint?>(null));
        A.CallTo(() => storage.SaveAsync(A<string>._, A<string>._, A<Checkpoint>._, A<CancellationToken>._)).Throws(new UnauthorizedAccessException());

        var run = () => Pipeline().RunAsync(Source(o => o with { CheckpointStorage = storage }));

        (await run.Should().ThrowAsync<PipelineExecutionException>()).WithInnerException<UnauthorizedAccessException>();
    }

    [Fact]
    public async Task The_checkpoint_key_does_not_change_with_the_assembly_version()
    {
        _ = await Pipeline().RunAsync(Source());

        VersionedKey.Should().Contain("Version=");
        CurrentKey.Should().NotContain("Version=");
        (await _storage.LoadAsync(NodeId, CurrentKey))!.GetAsOffset().Should().Be(30);
    }

    [Fact]
    public async Task A_checkpoint_under_the_old_versioned_key_is_used_then_replaced()
    {
        await _storage.SaveAsync(NodeId, VersionedKey, Checkpoint.FromOffset(25));
        var pipeline = Pipeline();

        (await pipeline.RunAsync(Source())).Should().BeTrue();

        pipeline.Written.Should().Equal(26, 27, 28, 29, 30);
        (await _storage.LoadAsync(NodeId, CurrentKey))!.GetAsOffset().Should().Be(30);

        // Otherwise deleting the new checkpoint, to read from the start, would bring the old one back.
        (await _storage.ExistsAsync(NodeId, VersionedKey)).Should().BeFalse();
    }

    private static TestReadOptions WhileReading(TestReadOptions options) => options with { CheckpointSaving = CheckpointSaving.WhileReading };

    private async Task<long?> SavedOffsetAsync() => (await _storage.LoadAsync(NodeId, CurrentKey))?.GetAsOffset();

    private static CheckpointPipeline<Row> Pipeline() => new(row => row.Id, NodeId);

    private TestSource<Row> Source(Func<TestReadOptions, TestReadOptions>? configure = null)
    {
        var options = new TestReadOptions
        {
            Database = _database,
            Query = "SELECT * FROM rows ORDER BY Id",
            CheckpointStrategy = CheckpointStrategy.Offset,
            CheckpointStorage = _storage,
            CheckpointInterval = new CheckpointIntervalConfiguration { RowCountInterval = 3 },
        };

        return new TestSource<Row>(configure?.Invoke(options) ?? options);
    }

    private void AddRows(int first, int count)
    {
        foreach (var id in Enumerable.Range(first, count))
            _ = _database.QueryResult.Rows.Add(id);
    }

    public sealed record Row
    {
        public int Id { get; init; }
    }
}
