using NPipeline.Connectors.Messaging.RoundTrip.Tests.Harnesses;
using NPipeline.Pipeline;

namespace NPipeline.Connectors.Messaging.RoundTrip.Tests;

/// <summary>What a plugin runs in the unload tests. It uses no assertion library: they cache the types they compare.</summary>
public static class PluginRoundTrip
{
    public static async Task RunAsync(string harnessType, object[] connection)
    {
        await using var harness = (MessagingHarness)Activator.CreateInstance(typeof(PluginRoundTrip).Assembly.GetType(harnessType, true)!, connection)!;
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var from = await harness.CreateDestinationAsync();
        var to = await harness.CreateDestinationAsync();
        Order[] orders = [Order.Create(1), Order.Create(2), Order.Create(3)];

        await harness.WriteAsync(from, orders.ToAsync(), new PipelineContext(), cts.Token);

        var messages = harness.ReadAsync<Order>(from, ReadSettings.Defaults, new PipelineContext(), cts.Token).Limit(orders.Length, cts.Token);
        await harness.WriteMessagesAsync(to, messages, new PipelineContext(), cts.Token);

        var read = await harness.ReadAsync<Order>(to, ReadSettings.Defaults, new PipelineContext(), cts.Token)
            .TakeAsync(orders.Length, TimeSpan.FromSeconds(30), m => m.AcknowledgeAsync());

        if (!read.Select(m => m.Body).SequenceEqual(orders))
            throw new InvalidOperationException("The plugin read back different messages.");
    }
}
