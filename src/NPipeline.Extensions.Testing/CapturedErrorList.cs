using System.Collections;

namespace NPipeline.Extensions.Testing;

/// <summary>
///     A list of captured exceptions that parallel workers can add to while a test reads it.
/// </summary>
/// <remarks>
///     Enumerating reads a snapshot, so errors captured after enumeration starts are not included. The type is not an
///     <see cref="ICollection{T}" />, because LINQ would then copy it by reading the count and the items separately,
///     and an error captured between the two would make the copy fail.
/// </remarks>
internal sealed class CapturedErrorList : IReadOnlyList<Exception>
{
    private readonly List<Exception> _errors = [];
    private readonly object _gate = new();

    public int Count
    {
        get
        {
            lock (_gate)
            {
                return _errors.Count;
            }
        }
    }

    public Exception this[int index]
    {
        get
        {
            lock (_gate)
            {
                return _errors[index];
            }
        }
    }

    public IEnumerator<Exception> GetEnumerator() => ((IEnumerable<Exception>)ToArray()).GetEnumerator();

    IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

    public void Add(Exception error)
    {
        lock (_gate)
        {
            _errors.Add(error);
        }
    }

    public void Clear()
    {
        lock (_gate)
        {
            _errors.Clear();
        }
    }

    public Exception[] ToArray()
    {
        lock (_gate)
        {
            return [.. _errors];
        }
    }
}
