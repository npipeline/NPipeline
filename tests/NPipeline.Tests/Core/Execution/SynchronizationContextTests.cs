using System.Collections.Concurrent;
using System.Runtime.CompilerServices;
using System.Text.RegularExpressions;
using AwesomeAssertions;
using NPipeline.Attributes.Nodes;
using NPipeline.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Reliability.Behavior;

namespace NPipeline.Tests.Core.Execution;

/// <summary>
///     A caller that blocks its own synchronization context while a pipeline runs, as WPF, WinForms and classic ASP.NET
///     callers can, must not deadlock.
/// </summary>
public sealed partial class SynchronizationContextTests
{
    [Theory]
    [InlineData("lambda sink")]
    [InlineData("keyed join")]
    public void ABlockingCaller_DoesNotDeadlock(string shape)
    {
        var completed = false;

        var thread = new Thread(() =>
        {
            SynchronizationContext.SetSynchronizationContext(new NeverRunsPostedWork());

            BehaviorPipeline.RunAsync(b =>
            {
                if (shape == "keyed join")
                {
                    var join = b.AddJoin<LeftRightJoin, Left, Right, int>("join");
                    _ = b.Connect(b.AddSource(_ => Delayed(new Left(1)), "left"), join).Connect(b.AddSource(_ => Delayed(new Right(1)), "right"), join);
                    _ = b.Connect(join, b.AddSink<int>(_ => { }, "sink"));
                }
                else
                    _ = b.Connect(b.AddSource(_ => Delayed(1, 2), "source"), b.AddSink<int>(_ => { }, "sink"));
            }).GetAwaiter().GetResult();

            completed = true;
        }) { IsBackground = true };

        thread.Start();
        _ = thread.Join(TimeSpan.FromSeconds(10));
        completed.Should().BeTrue();
    }

    /// <summary>
    ///     CA2007 does not look at <c>await foreach</c>, so nothing in the build reports a loop that captures the context.
    /// </summary>
    [Fact]
    public void EveryAwaitForeachInTheLibrary_DoesNotCaptureTheContext()
    {
        var root = Path.GetFullPath(Path.Combine(ThisFolder(), "..", "..", "..", "..", "src", "NPipeline"));
        List<string> captures = [];

        foreach (var file in Directory.EnumerateFiles(root, "*.cs", SearchOption.AllDirectories))
        {
            if (file.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
                continue;

            var source = File.ReadAllText(file);

            captures.AddRange(AwaitForeachHeader().Matches(source)
                .Where(header => !header.Value.Contains("ConfigureAwait(false)", StringComparison.Ordinal))
                .Select(header => $"{Path.GetRelativePath(root, file)}:{source.AsSpan(0, header.Index).Count('\n') + 1}"));
        }

        captures.Should().BeEmpty();
    }

    // Code only, not comments: from "await foreach" at the start of a line to the parenthesis that closes its header.
    [GeneratedRegex(@"^[ \t]*await foreach \((?>[^()]+|\((?<open>)|\)(?<-open>))*(?(open)(?!))\)", RegexOptions.Multiline)]
    private static partial Regex AwaitForeachHeader();

    private static string ThisFolder([CallerFilePath] string path = "") => Path.GetDirectoryName(path)!;

    private static async IAsyncEnumerable<T> Delayed<T>(params T[] items)
    {
        foreach (var item in items)
        {
            await Task.Delay(1).ConfigureAwait(false);
            yield return item;
        }
    }

    private sealed class NeverRunsPostedWork : SynchronizationContext
    {
        private readonly ConcurrentQueue<(SendOrPostCallback, object?)> _posted = new();

        public override void Post(SendOrPostCallback d, object? state)
        {
            _posted.Enqueue((d, state));
        }
    }

    public sealed record Left(int Key);

    public sealed record Right(int Key);

    [KeySelector(typeof(Left), nameof(Left.Key))]
    [KeySelector(typeof(Right), nameof(Right.Key))]
    public sealed class LeftRightJoin : KeyedJoinNode<int, Left, Right, int>
    {
        public override int CreateOutput(Left item1, Right item2) => item1.Key;
    }
}
