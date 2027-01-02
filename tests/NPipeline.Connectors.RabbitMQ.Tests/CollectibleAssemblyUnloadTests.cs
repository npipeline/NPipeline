using FakeItEasy;
using NPipeline.Connectors.RabbitMQ.Configuration;
using NPipeline.Connectors.RabbitMQ.Connection;
using NPipeline.Connectors.RabbitMQ.Nodes;
using NPipeline.Pipeline;
using NPipeline.Tests.Common;
using RabbitMQ.Client;

namespace NPipeline.Connectors.RabbitMQ.Tests;

/// <summary>
///     Retrying a plugin's messages must not keep a collectible (plugin) assembly loaded. The round trips cover the rest.
/// </summary>
public sealed class CollectibleAssemblyUnloadTests
{
    [Fact]
    public async Task Assembly_UnloadsAfterTheSinkRetriesAPublish()
    {
        var channel = A.Fake<IChannel>();
        var connection = A.Fake<IRabbitMqConnectionManager>();
        A.CallTo(() => connection.GetPooledChannelAsync(A<bool>._, A<CancellationToken>._)).Returns(channel);

        A.CallTo(channel)
            .Where(call => call.Method.Name == nameof(IChannel.BasicPublishAsync))
            .WithReturnType<ValueTask>()
            .ReturnsLazily(() => ValueTask.FromException(new TimeoutException()))
            .Once();

        var unloaded = await CollectiblePlugin.UnloadsAfterAsync(typeof(Plugin), nameof(Plugin.WriteAsync), connection);

        Fake.GetCalls(channel).Count(call => call.Method.Name == nameof(IChannel.BasicPublishAsync)).Should().Be(2);
        unloaded.Should().BeTrue();
    }

    public static class Plugin
    {
        public static async Task WriteAsync(IRabbitMqConnectionManager connection)
        {
            var sink = new RabbitMqSinkNode<Order>(new RabbitMqWriteOptions<Order> { Exchange = "orders", Connection = connection });
            await sink.ConsumeAsync(new DataFlow.DataStreams.InMemoryDataStream<Order>([new Order(1)], "orders"), new PipelineContext(), CancellationToken.None);
        }
    }

    public sealed record Order(int Id);
}
