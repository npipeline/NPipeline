using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using AwesomeAssertions;
using NPipeline.Attributes.Nodes;
using NPipeline.Configuration;
using NPipeline.DataFlow.Windowing;
using NPipeline.ErrorHandling;
using NPipeline.Extensions.Parallelism;
using NPipeline.Graph;
using NPipeline.Lineage;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Extensions.Lineage.Tests;

/// <summary>
///     A correlation id stands for one item. An item that is split or merged ends there, and the items made from it have ids
///     of their own and name it, so every item can be followed from its source to where it ended.
/// </summary>
public sealed class LineageIdentityTests
{
    private static readonly DateTimeOffset Start = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    #region Splits

    [Fact]
    public async Task Split_GivesEachOutputItsOwnId_AndEndsTheInput()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [1, 0, 3], "source");
            var expand = builder.AddSelectMany((int n) => Enumerable.Range(1, n).Select(i => $"{n}.{i}"), "expand");
            builder.Connect(source, expand).Connect(expand, LineageTestRun.AddRecordingSink<string>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);
        run.Delivered.Should().Equal("1.1", "3.1", "3.2", "3.3");

        var inputs = run.At("expand").Where(static r => r.IsTerminal).ToList();
        inputs.Select(static r => (r.Data, r.OutcomeReason, r.OutputEmissionCount)).Should().Equal(
            (1, LineageOutcomeReason.Emitted, 1),
            (0, LineageOutcomeReason.ConsumedWithoutEmission, 0),
            (3, LineageOutcomeReason.Emitted, 3));

        foreach (var output in run.At("sink"))
        {
            var input = inputs.Single(i => i.CorrelationId == output.ContributorCorrelationIds!.Single());
            output.Data.As<string>().Should().StartWith($"{input.Data}.");
            output.CorrelationId.Should().NotBe(input.CorrelationId);
        }
    }

    [Fact]
    public async Task Split_LetsSiblingsEndDifferently()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [new[] { 1, 2, 3 }], "source");
            var expand = builder.AddSelectMany((int[] n) => n, "expand");
            var filter = builder.AddFilter((int n) => n != 2, "filter");
            builder.Connect(source, expand).Connect(expand, filter).Connect(filter, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);

        run.FinalRecords.Where(static r => r.NodeId != "expand").Select(static r => (r.NodeId, r.Data, r.OutcomeReason)).Should().BeEquivalentTo([
            ("sink", (object?)1, LineageOutcomeReason.ConsumedWithoutEmission),
            ("filter", 2, LineageOutcomeReason.FilteredOut),
            ("sink", 3, LineageOutcomeReason.ConsumedWithoutEmission),
        ]);
    }

    [Fact]
    public async Task Split_IsLinkedToItsInput_InTheFastProfile()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [new[] { 1, 2 }], "source");
            var expand = builder.AddSelectMany((int[] n) => n, "expand");
            var pass = builder.AddFilter((int _) => true, "pass");
            builder.Connect(source, expand).Connect(expand, pass).Connect(pass, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, LineageOptions.FastLineage with { SampleEvery = 1 });

        run.Records.Should().OnlyContain(static r => r.IsTerminal, "the fast profile writes only where items end");
        var input = run.At("expand").Should().ContainSingle().Subject;
        run.At("sink").Should().HaveCount(2).And.OnlyContain(r => r.ContributorCorrelationIds!.Single() == input.CorrelationId);
    }

    [Fact]
    public async Task Split_KeepsItsLink_WhenTheItemHasTheMostRecordsItMay()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [new[] { 1, 2 }], "source");
            var first = builder.AddFilter((int[] _) => true, "first");
            var expand = builder.AddSelectMany((int[] n) => n, "expand");
            builder.Connect(source, first).Connect(first, expand).Connect(expand, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, LineageTestRun.Everything with { MaxHopRecordsPerItem = 1 });

        ShouldBeSound(run);
        var input = run.At("expand").Single(static r => r.IsTerminal);
        input.Truncated.Should().BeTrue();
        run.At("sink").Should().HaveCount(2).And.OnlyContain(r => r.ContributorCorrelationIds!.Single() == input.CorrelationId);
    }

    #endregion

    #region Batches

    [Fact]
    public async Task Batch_NamesExactlyTheItemsInIt()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 8).ToArray(), "source");
            var batch = builder.AddBatcher<int>("batch", 3, TimeSpan.FromMinutes(1));
            builder.Connect(source, batch).Connect(batch, LineageTestRun.AddRecordingSink<IReadOnlyCollection<int>>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);
        ShouldNameItsInputs(run, "batch", LineageOutcomeReason.Aggregated, static (IReadOnlyCollection<int> batch) => batch.Cast<object>());
        run.At("sink").Select(static r => r.InputContributorCount).Should().Equal(3, 3, 2);
    }

    [Fact]
    public async Task Unbatch_GivesEachItemItsOwnId()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 7).ToArray(), "source");
            var batch = builder.AddBatcher<int>("batch", 3, TimeSpan.FromMinutes(1));
            var unbatch = builder.AddReadOnlyCollectionUnbatcher<int>("unbatch");
            builder.Connect(source, batch).Connect(batch, unbatch).Connect(unbatch, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);
        run.Delivered.Should().Equal(0, 1, 2, 3, 4, 5, 6);
        run.At("sink").Select(static r => r.CorrelationId).Should().OnlyHaveUniqueItems().And.HaveCount(7);
        run.At("unbatch").Where(static r => r.IsTerminal).Select(static r => r.OutputEmissionCount).Should().Equal(3, 3, 1);
    }

    #endregion

    #region Aggregates

    [Fact]
    public async Task Aggregate_NamesExactlyTheItemsInTheGroup()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 10).ToArray(), "source");
            var aggregate = builder.AddAggregate<GroupByThirds, int, IReadOnlyList<int>>("aggregate");
            builder.Connect(source, aggregate).Connect(aggregate, LineageTestRun.AddRecordingSink<IReadOnlyList<int>>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);
        ShouldNameItsInputs(run, "aggregate", LineageOutcomeReason.Aggregated, static (IReadOnlyList<int> group) => group.Cast<object>());
    }

    [Fact]
    public async Task Aggregate_EndsAnItemOnce_WhenItIsInSeveralWindows_AndWhenItIsLate()
    {
        // Each item is in two sliding windows, except the last, whose windows closed when 60 arrived.
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [0, 5, 60, 1], "source");
            var aggregate = builder.AddAggregate<SlidingGroups, int, IReadOnlyList<int>>("aggregate");
            builder.Connect(source, aggregate).Connect(aggregate, LineageTestRun.AddRecordingSink<IReadOnlyList<int>>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);

        run.At("aggregate").Where(static r => r.IsTerminal).Select(static r => (r.Data, r.OutcomeReason)).Should().Equal(
            (0, LineageOutcomeReason.Aggregated),
            (5, LineageOutcomeReason.Aggregated),
            (60, LineageOutcomeReason.Aggregated),
            (1, LineageOutcomeReason.ConsumedWithoutEmission));

        ShouldNameItsInputs(run, "aggregate", LineageOutcomeReason.Aggregated, static (IReadOnlyList<int> group) => group.Cast<object>());
    }

    [Fact]
    public async Task Aggregate_EmitsClosedWindows_BeforeItsInputEnds()
    {
        var delivered = new TaskCompletionSource();

        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = builder.AddSource(Items, "source");
            var aggregate = builder.AddAggregate<SlidingGroups, int, IReadOnlyList<int>>("aggregate");
            var seen = builder.AddBranch((IReadOnlyList<int> _) =>
            {
                delivered.TrySetResult();
                return Task.CompletedTask;
            }, "seen");

            builder.Connect(source, aggregate).Connect(aggregate, seen).Connect(seen, LineageTestRun.AddRecordingSink<IReadOnlyList<int>>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);

        async IAsyncEnumerable<int> Items([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            yield return 0;
            yield return 60;

            // Lineage used to hold every output back until the input had ended, which here it never would.
            await delivered.Task.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken);
            yield return 61;
        }
    }

    [Fact]
    public async Task Aggregate_ListsNoMoreContributorsThanItMay_ButCountsThemAll()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 30).ToArray(), "source");
            var aggregate = builder.AddAggregate<GroupByThirds, int, IReadOnlyList<int>>("aggregate");
            builder.Connect(source, aggregate).Connect(aggregate, LineageTestRun.AddRecordingSink<IReadOnlyList<int>>(builder, "sink"));
        }, LineageTestRun.Everything with { MaxContributorsPerRecord = 4 });

        ShouldBeSound(run);

        run.At("sink").Should().HaveCount(3).And.OnlyContain(static r =>
            r.ContributorCorrelationIds!.Count == 4 && r.ContributorInputIndices!.Count == 4 && r.InputContributorCount == 10);
    }

    #endregion

    #region Joins

    [Theory]
    [InlineData(typeof(InnerJoin))]
    [InlineData(typeof(OneToOneJoin))]
    [InlineData(typeof(WindowedJoin))]
    public async Task Join_NamesThePairBehindEachOutput_AndEndsUnmatchedItems(Type join)
    {
        var run = await RunJoinAsync(join, [new Left(1), new Left(2), new Left(3)], [new Right(2), new Right(3), new Right(4)]);

        ShouldBeSound(run);
        run.Delivered.Should().BeEquivalentTo([new Pair(new Left(2), new Right(2)), new Pair(new Left(3), new Right(3))]);
        ShouldNameItsInputs(run, "join", LineageOutcomeReason.Joined, static (Pair pair) => pair.Sides);

        run.At("join").Where(static r => r.OutcomeReason == LineageOutcomeReason.ConsumedWithoutEmission).Select(static r => r.Data)
            .Should().BeEquivalentTo(new object[] { new Left(1), new Right(4) });
    }

    [Theory]
    [InlineData(typeof(OuterJoin))]
    [InlineData(typeof(OneToOneOuterJoin))]
    [InlineData(typeof(WindowedOuterJoin))]
    public async Task OuterJoin_GivesUnmatchedItemsAnOutputOfTheirOwn(Type join)
    {
        var run = await RunJoinAsync(join, [new Left(1), new Left(2)], [new Right(2), new Right(3)]);

        ShouldBeSound(run);
        run.Delivered.Should().BeEquivalentTo([new Pair(new Left(1), null), new Pair(new Left(2), new Right(2)), new Pair(null, new Right(3))]);
        ShouldNameItsInputs(run, "join", LineageOutcomeReason.Joined, static (Pair pair) => pair.Sides);
    }

    [Fact]
    public async Task Join_GivesEachPairItsOwnId_AndEndsAnItemOnce_WhenItMatchesSeveral()
    {
        var run = await RunJoinAsync(typeof(InnerJoin), [new Left(1, "a"), new Left(1, "b")], [new Right(1, "x"), new Right(1, "y"), new Right(1, "z")]);

        ShouldBeSound(run);
        run.Delivered.Should().HaveCount(6);
        ShouldNameItsInputs(run, "join", LineageOutcomeReason.Joined, static (Pair pair) => pair.Sides);
        run.At("join").Count(static r => r.IsTerminal).Should().Be(5);
    }

    [Fact]
    public async Task SlidingJoin_EndsAnItemOnce_WhereverItMatched()
    {
        // Windows are 20 long and start every 10. 9 and 12 share two of them, so they join twice; 45 is never matched.
        var run = await RunJoinAsync(typeof(SlidingJoin), [new Left(1, At: 9), new Left(2, At: 45)], [new Right(1, At: 12)]);

        ShouldBeSound(run);
        run.Delivered.Should().OnlyContain(static pair => pair is Pair).And.NotBeEmpty();

        run.At("join").Where(static r => r.IsTerminal).Select(static r => (((IJoined)r.Data!).Id, r.OutcomeReason)).Should().BeEquivalentTo([
            (1, LineageOutcomeReason.Joined), (1, LineageOutcomeReason.Joined), (2, LineageOutcomeReason.ConsumedWithoutEmission),
        ]);
    }

    [Theory]
    [InlineData(typeof(OneToOneJoin), LineageOutcomeReason.ConsumedWithoutEmission)]
    [InlineData(typeof(DeadLetteringJoin), LineageOutcomeReason.DeadLettered)]
    public async Task OneToOneJoin_EndsDuplicates(Type join, LineageOutcomeReason expected)
    {
        var run = await RunJoinAsync(join, [new Left(1, "first"), new Left(1, "second")], [new Right(1)]);

        ShouldBeSound(run);
        var pair = run.Delivered.Should().ContainSingle().Which.Should().BeOfType<Pair>().Subject;
        var end = run.At("join").Should().ContainSingle(r => r.OutcomeReason == expected).Subject;
        end.IsTerminal.Should().BeTrue();
        end.Data.Should().BeOfType<Left>().Which.Should().NotBe(pair.Left);

        if (expected == LineageOutcomeReason.DeadLettered)
            run.DeadLetters.Should().ContainSingle().Which.Attribution.CorrelationId.Should().Be(end.CorrelationId);
    }

    #endregion

    #region Nodes that do not report

    [Theory]
    [InlineData(typeof(FilteringJoin))]
    [InlineData(typeof(HandWrittenJoin))]
    public async Task CustomJoin_StillGivesEachOutputItsOwnId_AndEndsItsInputs(Type join)
    {
        var run = await RunJoinAsync(join, [new Left(1), new Left(2), new Left(3)], [new Right(1), new Right(2), new Right(3), new Right(4)]);

        ShouldBeSound(run);
        run.Delivered.Should().BeEquivalentTo([new Pair(new Left(2), new Right(2)), new Pair(new Left(3), new Right(3))]);

        // What it made each output from is not known, so the outputs name everything it read.
        run.At("sink").Should().OnlyContain(static r => r.ContributorCorrelationIds!.Count == 7 && r.InputContributorCount == 7);
        run.At("join").Count(static r => r.IsTerminal).Should().Be(7);
    }

    [Fact]
    public async Task AggregateThatReplacesTheBaseAggregation_StillGivesEachOutputItsOwnId()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 10).ToArray(), "source");
            var aggregate = builder.AddAggregate<GroupByThirdsExceptEmpty, int, IReadOnlyList<int>>("aggregate");
            builder.Connect(source, aggregate).Connect(aggregate, LineageTestRun.AddRecordingSink<IReadOnlyList<int>>(builder, "sink"));
        }, LineageTestRun.Everything);

        ShouldBeSound(run);
        run.Delivered.Should().HaveCount(2);
        run.At("sink").Should().OnlyContain(static r => r.InputContributorCount == 10);
    }

    #endregion

    #region Sampling

    [Theory]
    [InlineData(0, 0)]
    [InlineData(5, 5)]
    [InlineData(50, 20)]
    public async Task SampleFirst_CollectsTheFirstItemsOfEverySource(int first, int expectedPerSource)
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            foreach (var name in new[] { "a", "b" })
            {
                var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 20).ToArray(), $"source-{name}");
                builder.Connect(source, LineageTestRun.AddRecordingSink<int>(builder, $"sink-{name}"));
            }
        }, LineageTestRun.Everything with { SampleFirst = first, SampleEvery = int.MaxValue });

        foreach (var sink in new[] { "sink-a", "sink-b" })
            run.At(sink).Select(static r => r.Data).Should().Equal(Enumerable.Range(0, expectedPerSource).Cast<object>());
    }

    [Fact]
    public async Task ItemMadeFromASampledItem_IsCollected_AndNamesOnlyTheSampledOnes()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 9).ToArray(), "source");
            var aggregate = builder.AddAggregate<GroupByThirds, int, IReadOnlyList<int>>("aggregate");
            var expand = builder.AddSelectMany((IReadOnlyList<int> group) => group, "expand");
            builder.Connect(source, aggregate).Connect(aggregate, expand).Connect(expand, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, LineageTestRun.Everything with { SampleFirst = 1, SampleEvery = int.MaxValue });

        ShouldBeSound(run);
        run.Delivered.Should().HaveCount(9);

        var group = run.At("aggregate").Should().ContainSingle(static r => !r.IsTerminal).Subject;
        group.Data.As<IReadOnlyList<int>>().Should().Equal(0, 3, 6);
        group.ContributorCorrelationIds.Should().Equal(run.At("aggregate").Single(static r => r.IsTerminal).CorrelationId);
        group.InputContributorCount.Should().Be(3);
        run.At("sink").Select(static r => r.Data).Should().Equal(0, 3, 6);
    }

    #endregion

    #region Dead letters

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task DeadLetter_CarriesTheIdOfTheItem(bool parallel)
    {
        var run = await LineageTestRun.RunAsync(builder => DefineFailingTransform(builder, new DeadLetteringPolicy(), parallel), LineageTestRun.Everything);

        ShouldBeSound(run);

        var ended = run.At("transform").Where(static r => r.OutcomeReason == LineageOutcomeReason.DeadLettered)
            .ToDictionary(static r => (int)r.Data!, static r => (Guid?)r.CorrelationId);

        run.DeadLetters.ToDictionary(static d => (int)d.Item, static d => d.Attribution.CorrelationId).Should().HaveCount(5).And.BeEquivalentTo(ended);
    }

    [Fact]
    public async Task DeadLetter_HasNoId_WithoutLineage()
    {
        var run = await LineageTestRun.RunAsync(builder =>
        {
            var source = LineageTestRun.AddItems(builder, [7], "source");
            var transform = builder.AddTransform(int (int _) => throw new InvalidOperationException("seven"), "transform");
            builder.AddResiliencePolicy(transform, new DeadLetteringPolicy());
            builder.Connect(source, transform).Connect(transform, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
        }, null);

        run.DeadLetters.Should().ContainSingle().Which.Attribution.CorrelationId.Should().BeNull();
    }

    [Theory]
    [InlineData(ResilienceDecision.Skip, LineageOutcomeReason.FilteredOut, false)]
    [InlineData(ResilienceDecision.Skip, LineageOutcomeReason.FilteredOut, true)]
    [InlineData(ResilienceDecision.DeadLetter, LineageOutcomeReason.DeadLettered, false)]
    public async Task ItemFailure_CarriesTheIdOfTheItem_OnEveryAttempt(ResilienceDecision decision, LineageOutcomeReason expected, bool parallel)
    {
        var policy = new RetryOncePolicy(decision);

        var run = await LineageTestRun.RunAsync(builder => DefineFailingTransform(builder, policy, parallel), LineageTestRun.Everything);

        ShouldBeSound(run);

        var ended = run.At("transform").Where(r => r.OutcomeReason == expected)
            .Select(static r => ((int)r.Data!, (Guid?)r.CorrelationId)).ToList();

        ended.Should().HaveCount(5);
        policy.Failures.Where(static f => f.Attempt == 1).Select(static f => (f.Item, f.CorrelationId)).Should().BeEquivalentTo(ended);
        policy.Failures.Where(static f => f.Attempt == 2).Select(static f => (f.Item, f.CorrelationId)).Should().BeEquivalentTo(ended);
    }

    [Fact]
    public async Task ItemFailure_CarriesTheIdOfTheItem_WhenItFailsTheRun()
    {
        var policy = new RetryOncePolicy(ResilienceDecision.Fail);

        var run = () => LineageTestRun.RunAsync(builder => DefineFailingTransform(builder, policy), LineageTestRun.Everything);

        await run.Should().ThrowAsync<Exception>();
        policy.Failures.Should().HaveCount(2).And.OnlyContain(static f => f.Item == 7 && f.CorrelationId != null);
        policy.Failures.Select(static f => f.CorrelationId).Distinct().Should().ContainSingle();
    }

    [Fact]
    public async Task ItemFailure_HasNoId_WithoutLineage()
    {
        var policy = new RetryOncePolicy(ResilienceDecision.Skip);

        await LineageTestRun.RunAsync(builder => DefineFailingTransform(builder, policy), null);

        policy.Failures.Should().HaveCount(10).And.OnlyContain(static f => f.CorrelationId == null);
    }

    #endregion

    #region Helpers

    /// <summary>
    ///     What holds for every run whose pipeline does not fan out: each id ends exactly once, no record is written twice, and
    ///     an item names as its contributors only items that were recorded and had ended.
    /// </summary>
    private static void ShouldBeSound(LineageTestRun run)
    {
        run.Records.Should().NotBeEmpty();

        run.Records.GroupBy(static r => r.CorrelationId).Should().OnlyContain(static item => item.Count(r => r.IsTerminal) == 1,
            "an item ends once");

        run.Records.Select(static r => (r.CorrelationId, r.NodeId, r.IsTerminal)).Should().OnlyHaveUniqueItems("a record is written once");

        var ended = run.FinalRecords.Select(static r => r.CorrelationId).ToHashSet();
        run.Records.SelectMany(static r => r.ContributorCorrelationIds ?? []).Should().OnlyContain(id => ended.Contains(id));
    }

    /// <summary>
    ///     Checks the contributors an output lists against what is in the output itself.
    /// </summary>
    private static void ShouldNameItsInputs<TOut>(LineageTestRun run, string nodeId, LineageOutcomeReason reason, Func<TOut, IEnumerable<object>> inputsOf)
    {
        var inputs = run.At(nodeId).Where(static r => r.IsTerminal).ToDictionary(static r => r.CorrelationId, static r => r.Data);
        var outputs = run.At(nodeId).Where(static r => !r.IsTerminal).ToList();

        outputs.Should().HaveCount(run.Delivered.Count);

        foreach (var output in outputs)
        {
            var expected = inputsOf((TOut)output.Data!).ToList();
            output.OutcomeReason.Should().Be(reason);
            output.InputContributorCount.Should().Be(expected.Count);
            output.ContributorCorrelationIds!.Select(id => inputs[id]).Should().BeEquivalentTo(expected);
        }
    }

    /// <summary>
    ///     Fifty numbers through a transform that always fails on five of them.
    /// </summary>
    private static void DefineFailingTransform(PipelineBuilder builder, IResiliencePolicy policy, bool parallel = false)
    {
        var source = LineageTestRun.AddItems(builder, Enumerable.Range(0, 50).ToArray(), "source");

        var transform = builder.AddTransform((int n) => n % 10 == 7
            ? throw new InvalidOperationException("seven")
            : n, "transform");

        if (parallel)
            transform.RunParallel(builder, static options => options.MaxDegreeOfParallelism(4));

        builder.WithResilience(transform, static options => options with { ItemRetry = new ItemRetryOptions { MaxRetries = 1 } });
        builder.AddResiliencePolicy(transform, policy);
        builder.Connect(source, transform).Connect(transform, LineageTestRun.AddRecordingSink<int>(builder, "sink"));
    }

    private static Task<LineageTestRun> RunJoinAsync(Type join, Left[] left, Right[] right) =>
        LineageTestRun.RunAsync(builder =>
        {
            var handle = (JoinNodeHandle<Left, Right, Pair>)typeof(PipelineBuilder).GetMethod(nameof(PipelineBuilder.AddJoin))!
                .MakeGenericMethod(join, typeof(Left), typeof(Right), typeof(Pair)).Invoke(builder, ["join"])!;

            builder.Connect(LineageTestRun.AddItems(builder, left, "left"), handle);
            builder.Connect(LineageTestRun.AddItems(builder, right, "right"), handle);
            builder.Connect(handle, LineageTestRun.AddRecordingSink<Pair>(builder, "sink"));
        }, LineageTestRun.Everything);

    private const string Id = nameof(IJoined.Id);

    private interface IJoined
    {
        int Id { get; }
    }

    private sealed record Left(int Id, string Name = "", int At = 0) : IJoined;

    private sealed record Right(int Id, string Name = "", int At = 0) : IJoined;

    private sealed record Pair(Left? Left, Right? Right)
    {
        public IEnumerable<object> Sides => new object?[] { Left, Right }.OfType<object>();
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private class InnerJoin : KeyedJoinNode<int, Left, Right, Pair>
    {
        public override Pair CreateOutput(Left left, Right right) => new(left, right);

        public override Pair CreateOutputFromLeft(Left left) => new(left, null);

        public override Pair CreateOutputFromRight(Right right) => new(null, right);
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class OuterJoin : InnerJoin
    {
        public OuterJoin()
        {
            JoinType = JoinType.FullOuter;
        }
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private class OneToOneJoin : InnerJoin
    {
        public OneToOneJoin()
        {
            Cardinality = JoinCardinality.OneToOne;
        }
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class OneToOneOuterJoin : OneToOneJoin
    {
        public OneToOneOuterJoin()
        {
            JoinType = JoinType.FullOuter;
        }
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class DeadLetteringJoin : OneToOneJoin
    {
        public DeadLetteringJoin()
        {
            DuplicateKeyPolicy = DuplicateKeyPolicy.DeadLetter;
        }
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private class WindowedJoin(WindowAssigner windows) : TimeWindowedJoinNode<int, Left, Right, Pair>(windows, static l => Start.AddSeconds(l.At),
        static r => Start.AddSeconds(r.At), TimeSpan.Zero)
    {
        public WindowedJoin() : this(WindowAssigner.Tumbling(TimeSpan.FromMinutes(1)))
        {
        }

        public override Pair CreateOutput(Left left, Right right) => new(left, right);

        public override Pair CreateOutputFromLeft(Left left) => new(left, null);

        public override Pair CreateOutputFromRight(Right right) => new(null, right);
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class WindowedOuterJoin : WindowedJoin
    {
        public WindowedOuterJoin()
        {
            JoinType = JoinType.FullOuter;
        }
    }

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class SlidingJoin() : WindowedJoin(WindowAssigner.Sliding(TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(10)));

    [KeySelector(typeof(Left), Id)]
    [KeySelector(typeof(Right), Id)]
    private sealed class FilteringJoin : InnerJoin
    {
        protected override IAsyncEnumerable<Pair> ExecuteJoinAsync(IAsyncEnumerable<JoinInput<Left, Right>> input, PipelineContext context,
            CancellationToken cancellationToken) =>
            base.ExecuteJoinAsync(input, context, cancellationToken).Where(static pair => pair.Left!.Id != 1);
    }

    private sealed class HandWrittenJoin : IJoinNode<Left, Right, Pair>
    {
        public async IAsyncEnumerable<Pair> JoinAsync(IAsyncEnumerable<Left> left, IAsyncEnumerable<Right> right, PipelineContext context,
            [EnumeratorCancellation] CancellationToken cancellationToken)
        {
            var byId = await right.ToDictionaryAsync(static r => r.Id, cancellationToken: cancellationToken);

            await foreach (var item in left.WithCancellation(cancellationToken))
            {
                if (item.Id != 1)
                    yield return new Pair(item, byId[item.Id]);
            }
        }
    }

    private class GroupByThirds(AggregateNodeConfiguration<int> configuration) : AdvancedAggregateNode<int, int, List<int>, IReadOnlyList<int>>(configuration)
    {
        public GroupByThirds() : this(new AggregateNodeConfiguration<int>(WindowAssigner.Tumbling(TimeSpan.FromMinutes(1)), static _ => Start))
        {
        }

        public override int GetKey(int item) => item % 3;

        public override List<int> CreateAccumulator() => [];

        public override List<int> Accumulate(List<int> accumulator, int item)
        {
            accumulator.Add(item);
            return accumulator;
        }

        public override IReadOnlyList<int> GetResult(int key, IWindow window, List<int> accumulator) => accumulator;
    }

    private sealed class SlidingGroups() : GroupByThirds(new AggregateNodeConfiguration<int>(
        WindowAssigner.Sliding(TimeSpan.FromSeconds(20), TimeSpan.FromSeconds(10)), static item => Start.AddSeconds(item), TimeSpan.Zero))
    {
        public override int GetKey(int item) => 0;
    }

    private sealed class GroupByThirdsExceptEmpty : GroupByThirds, IAggregateNode<int, IReadOnlyList<int>>
    {
        IAsyncEnumerable<IReadOnlyList<int>> IAggregateNode<int, IReadOnlyList<int>>.AggregateAsync(IAsyncEnumerable<int> input, PipelineContext context,
            CancellationToken cancellationToken) =>
            AggregateAsync(input, context, cancellationToken).Where(static group => group[0] != 0);
    }

    private sealed class RetryOncePolicy(ResilienceDecision then) : ResiliencePolicyBase
    {
        public ConcurrentQueue<(int Item, int Attempt, Guid? CorrelationId)> Failures { get; } = new();

        public override ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken)
        {
            Failures.Enqueue(((int)(object)failure.Item!, failure.Attempt, failure.CorrelationId));

            return ValueTask.FromResult(failure.Attempt == 1
                ? ResilienceDecision.Retry
                : then);
        }
    }

    private sealed class DeadLetteringPolicy : IResiliencePolicy
    {
        public ValueTask<ResilienceDecision> DecideNodeFailureAsync(NodeFailure failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.Fail);

        public ValueTask<ResilienceDecision> DecideRestartAsync(StreamFailure failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.Fail);

        public ValueTask<ResilienceDecision> DecideItemFailureAsync<TIn>(ItemFailure<TIn> failure, CancellationToken cancellationToken) =>
            ValueTask.FromResult(ResilienceDecision.DeadLetter);
    }

    #endregion
}
