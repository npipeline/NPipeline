using System.Reflection;
using NPipeline.Pipeline;
using NPipeline.Reliability;

namespace NPipeline.ErrorHandling;

/// <summary>
///     Default implementation of <see cref="IErrorHandlerFactory" />, which creates dead-letter sinks and resilience
///     policies with their public parameterless constructor.
/// </summary>
public sealed class DefaultErrorHandlerFactory : IErrorHandlerFactory
{
    /// <summary>
    ///     Creates an instance of the specified dead-letter sink type.
    /// </summary>
    /// <param name="sinkType">The type of the dead-letter sink to create.</param>
    /// <returns>The sink.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a dead-letter sink, has no public parameterless constructor, or its constructor threw.
    /// </exception>
    public IDeadLetterSink? CreateDeadLetterSink(Type sinkType) =>
        Create<IDeadLetterSink>(sinkType, nameof(PipelineBuilder.AddDeadLetterSink));

    /// <summary>
    ///     Creates an instance of the specified resilience policy type.
    /// </summary>
    /// <param name="policyType">The type of the resilience policy to create.</param>
    /// <returns>The policy.</returns>
    /// <exception cref="InvalidOperationException">
    ///     The type is not a resilience policy, has no public parameterless constructor, or its constructor threw.
    /// </exception>
    public IResiliencePolicy? CreateResiliencePolicy(Type policyType) =>
        Create<IResiliencePolicy>(policyType, nameof(PipelineBuilder.AddResiliencePolicy));

    private static T? Create<T>(Type type, string builderMethod) where T : class
    {
        ArgumentNullException.ThrowIfNull(type);

        if (!typeof(T).IsAssignableFrom(type))
            throw new InvalidOperationException($"Type '{type.FullName}' does not implement {typeof(T).Name}.");

        try
        {
            return (T?)Activator.CreateInstance(type);
        }
        catch (MissingMethodException ex)
        {
            throw new InvalidOperationException(
                $"Type '{type.FullName}' is abstract or has no public parameterless constructor. " +
                $"Pass an instance to {builderMethod}, or run the pipeline through dependency injection.", ex);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is { } cause)
        {
            throw new InvalidOperationException($"The constructor of '{type.FullName}' threw {cause.GetType().Name}: {cause.Message}", cause);
        }
    }
}
