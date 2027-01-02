using System.Text.Json.Nodes;
using NPipeline.Tests.Common;

namespace NPipeline.Extensions.AI.Decisions.Jev.Tests;

/// <summary>Classifying a plugin's items must not keep its collectible assembly loaded.</summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Fact]
    public async Task Assembly_UnloadsAfterClassifying()
    {
        Assert.True(await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.ClassifyAsync)));
    }

    public static class Plugin
    {
        public static async Task ClassifyAsync()
        {
            var options = new JevChoiceClassifierOptionsBuilder<Ticket, Team>()
                .WithState(ticket => ticket)
                .WithInstructions("Which team?")
                .AddChoice(Team.Billing, "billing")
                .AddChoice(Team.Technical, "technical")
                .Build();

            var client = new Client();
            var result = await new JevChoiceClassifier<Ticket, Team>(client, options).ClassifyAsync(new Ticket("site is down"));

            if (result.Label != Team.Technical || client.State?["Message"]?.GetValue<string>() != "site is down")
                throw new InvalidOperationException("The plugin got the wrong classification.");
        }
    }

    public sealed record Ticket(string Message);

    public enum Team
    {
        Billing,
        Technical,
    }

    private sealed class Client : IJevClient
    {
        public JsonNode? State { get; private set; }

        public string DefaultModel => "jev-latest";

        public ValueTask<JevSystemOneResponse> EvaluateAsync(
            JsonNode? state,
            IReadOnlyDictionary<string, JevQuestion> questions,
            string? model = null,
            CancellationToken cancellationToken = default)
        {
            State = state;
            var answer = new JevChoiceAnswer("technical", 1, new Dictionary<string, double> { ["billing"] = 0, ["technical"] = 1 });

            return ValueTask.FromResult(new JevSystemOneResponse("jev", new Dictionary<string, JevAnswer> { [questions.Keys.Single()] = answer }, new JevUsage(1, 1)));
        }
    }
}
