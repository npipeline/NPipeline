using NPipeline.Reliability;

namespace NPipeline.ErrorHandling;

/// <summary>
///     A factory for creating the dead-letter sinks and resilience policies that a pipeline configures by type.
/// </summary>
public interface IErrorHandlerFactory
{
    /// <summary>
    ///     Creates an instance of the specified dead-letter sink type.
    /// </summary>
    /// <param name="sinkType">The type of the dead-letter sink to create.</param>
    /// <returns>An instance of <see cref="IDeadLetterSink" />.</returns>
    /// <remarks>
    ///     Throw when the sink cannot be created; the exception becomes the cause of the failed run. Returning null also
    ///     fails the run, but without a cause.
    /// </remarks>
    IDeadLetterSink? CreateDeadLetterSink(Type sinkType);

    /// <summary>
    ///     Creates an instance of the specified resilience policy type.
    /// </summary>
    /// <param name="policyType">The type of the resilience policy to create.</param>
    /// <returns>An instance of <see cref="IResiliencePolicy" />.</returns>
    /// <remarks>
    ///     The default implementation uses the type's public parameterless constructor. Throw when the policy cannot be
    ///     created; the exception becomes the cause of the failed run. Returning null also fails the run, but without a
    ///     cause.
    /// </remarks>
    IResiliencePolicy? CreateResiliencePolicy(Type policyType) => new DefaultErrorHandlerFactory().CreateResiliencePolicy(policyType);

    /// <summary>
    ///     Whether the caller owns <paramref name="instance" /> and must dispose it. Return false only for instances
    ///     whose lifetime a container manages.
    /// </summary>
    /// <param name="instance">An instance previously returned by <see cref="CreateDeadLetterSink" /> or
    ///     <see cref="CreateResiliencePolicy" />.</param>
    /// <returns><see langword="true" /> when the caller owns the instance; otherwise <see langword="false" />.</returns>
    bool CallerOwnsCreatedInstance(object instance) => true;
}
