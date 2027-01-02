using NPipeline.Extensions.AI.Chat.Configuration;
using NPipeline.Extensions.AI.Chat.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Common;

namespace NPipeline.Extensions.AI.Chat.Tests;

/// <summary>Reading responses into a plugin's types must not keep its collectible assembly loaded.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Theory]
    [InlineData(nameof(Plugin.TransformAsync))]
    [InlineData(nameof(Plugin.TransformBatchAsync))]
    public async Task Assembly_UnloadsAfter(string action)
    {
        Assert.True(await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), action));
    }

    public static class Plugin
    {
        public static async Task TransformAsync()
        {
            var node = new ChatTransformNode<Comment, Label>(FakeChatClient.ThatReturns("""{"category":"Greeting"}"""))
            {
                Options = new ChatTransformOptions<Comment, Label>("Classify.", comment => comment.Text),
            };

            var label = await node.TransformAsync(new Comment("hello"), new PipelineContext(), CancellationToken.None);

            if (label.Category != "Greeting")
                throw new InvalidOperationException("The plugin read the wrong response.");
        }

        public static async Task TransformBatchAsync()
        {
            var node = new ChatBatchedTransformNode<Comment, Label>(FakeChatClient.ThatReturns("""[{"category":"Greeting"}]"""))
            {
                Options = new ChatBatchedTransformOptions<Comment, Label>("Classify.", batch => batch.First().Text, UseNativeStructuredOutput: true),
            };

            var labels = await node.TransformAsync([new Comment("hello")], new PipelineContext(), CancellationToken.None);

            if (labels.Single().Category != "Greeting")
                throw new InvalidOperationException("The plugin read the wrong response.");
        }
    }

    public sealed record Comment(string Text);

    public sealed record Label(string Category);
}
