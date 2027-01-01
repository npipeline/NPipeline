using AwesomeAssertions;
using NPipeline.ErrorHandling;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.Tests.ErrorHandling;

/// <summary>
///     Tests for <see cref="DefaultErrorHandlerFactory" /> dead-letter sink and resilience policy creation behavior.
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

    #region CreateResiliencePolicy Tests

    [Fact]
    public void CreateResiliencePolicy_WithValidPolicyType_ReturnsInstance()
    {
        _factory.CreateResiliencePolicy(typeof(TestPolicy)).Should().BeOfType<TestPolicy>();
    }

    [Theory]
    [InlineData(typeof(bool), "does not implement")]
    [InlineData(typeof(PolicyWithoutParameterlessConstructor), "AddResiliencePolicy, or run the pipeline through dependency injection")]
    [InlineData(typeof(ResiliencePolicyBase), "abstract")]
    [InlineData(typeof(ThrowingPolicyConstructor), "Rules file is missing")]
    public void CreateResiliencePolicy_WhenThePolicyCannotBeCreated_ThrowsNamingTheTypeAndTheReason(Type policyType, string reason)
    {
        var act = () => _factory.CreateResiliencePolicy(policyType);

        act.Should().Throw<InvalidOperationException>().Which.Message.Should().Contain(policyType.FullName!).And.Contain(reason);
    }

    #endregion

    #region Test Fixtures

    private sealed class TestPolicy : ResiliencePolicyBase;

    private sealed class PolicyWithoutParameterlessConstructor(string rules) : ResiliencePolicyBase
    {
        public override string ToString() => rules;
    }

    private sealed class ThrowingPolicyConstructor : ResiliencePolicyBase
    {
        public ThrowingPolicyConstructor()
        {
            throw new IOException("Rules file is missing");
        }
    }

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
