using System.Reflection;

namespace NPipeline.ErrorHandling;

/// <summary>
///     Default implementation of <see cref="IErrorHandlerFactory" />, which creates dead-letter sinks with their public
///     parameterless constructor.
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
    public IDeadLetterSink? CreateDeadLetterSink(Type sinkType)
    {
        ArgumentNullException.ThrowIfNull(sinkType);

        if (!typeof(IDeadLetterSink).IsAssignableFrom(sinkType))
            throw new InvalidOperationException($"Type '{sinkType.FullName}' does not implement {nameof(IDeadLetterSink)}.");

        try
        {
            return (IDeadLetterSink?)Activator.CreateInstance(sinkType);
        }
        catch (MissingMethodException ex)
        {
            throw new InvalidOperationException(
                $"Type '{sinkType.FullName}' is abstract or has no public parameterless constructor. " +
                "Pass an instance to AddDeadLetterSink, or run the pipeline through dependency injection.", ex);
        }
        catch (TargetInvocationException ex) when (ex.InnerException is { } cause)
        {
            throw new InvalidOperationException($"The constructor of '{sinkType.FullName}' threw {cause.GetType().Name}: {cause.Message}", cause);
        }
    }
}
