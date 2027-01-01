using AwesomeAssertions;
using NPipeline.ErrorHandling;
using NPipeline.Pipeline;

namespace NPipeline.Tests.ErrorHandling;

/// <summary>
///     Tests for <see cref="DefaultErrorHandlerFactory" /> dead-letter sink creation behavior.
/// </summary>
public sealed class DefaultErrorHandlerFactoryTests
{
    private readonly DefaultErrorHandlerFactory _factory = new();

    #region CreateDeadLetterSink Tests

    [Fact]
    public void CreateDeadLetterSink_WithValidDeadLetterSinkType_ReturnsInstance()
    {
        // Arrange
        var sinkType = typeof(TestDeadLetterSink);

        // Act
        var result = _factory.CreateDeadLetterSink(sinkType);

        // Assert
        result.Should().NotBeNull();
        result.Should().BeOfType<TestDeadLetterSink>();
    }

    [Theory]
    [InlineData(typeof(bool), "does not implement")]
    [InlineData(typeof(SinkWithoutParameterlessConstructor), "parameterless constructor")]
    [InlineData(typeof(AbstractDeadLetterSink), "abstract")]
    [InlineData(typeof(ThrowingSinkConstructor), "Disk failure during init")]
    public void CreateDeadLetterSink_WhenTheSinkCannotBeCreated_ThrowsNamingTheTypeAndTheReason(Type sinkType, string reason)
    {
        var act = () => _factory.CreateDeadLetterSink(sinkType);

        act.Should().Throw<InvalidOperationException>().Which.Message.Should().Contain(sinkType.FullName!).And.Contain(reason);
    }

    #endregion

    #region Test Fixtures

    private sealed class TestDeadLetterSink : IDeadLetterSink
    {
        public Task HandleAsync(
            DeadLetterEnvelope envelope,
            PipelineContext context,
            CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private abstract class AbstractDeadLetterSink : IDeadLetterSink
    {
        public abstract Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken);
    }

    private sealed class ThrowingSinkConstructor : IDeadLetterSink
    {
        public ThrowingSinkConstructor()
        {
            throw new IOException("Disk failure during init");
        }

        public Task HandleAsync(
            DeadLetterEnvelope envelope,
            PipelineContext context,
            CancellationToken cancellationToken) =>
            Task.CompletedTask;
    }

    private sealed class SinkWithoutParameterlessConstructor(string connectionString) : IDeadLetterSink
    {
        public Task HandleAsync(DeadLetterEnvelope envelope, PipelineContext context, CancellationToken cancellationToken) =>
            Task.FromResult(connectionString);
    }

    #endregion
}
