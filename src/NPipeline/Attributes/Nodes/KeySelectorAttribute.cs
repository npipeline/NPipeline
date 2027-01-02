using NPipeline.Nodes;

namespace NPipeline.Attributes.Nodes;

/// <summary>
///     Names the properties that make up the key of one input of a keyed join. Apply it once for each input.
/// </summary>
/// <remarks>
///     When both inputs have the same type, one attribute that names the type serves both. To use a different key on each,
///     name the side instead:
///     <code>
/// [KeySelector(JoinInputSide.Left, nameof(Employee.ManagerId))]
/// [KeySelector(JoinInputSide.Right, nameof(Employee.Id))]
/// public sealed class ManagerJoin : KeyedJoinNode&lt;int, Employee, Employee, Report&gt;
/// </code>
/// </remarks>
[AttributeUsage(AttributeTargets.Class, Inherited = false, AllowMultiple = true)]
public sealed class KeySelectorAttribute : Attribute
{
    /// <summary>
    ///     Names the key of the input that has a type.
    /// </summary>
    /// <param name="targetType">The type of the input.</param>
    /// <param name="keyPropertyNames">The properties that make up the key.</param>
    public KeySelectorAttribute(Type targetType, params string[] keyPropertyNames)
        : this(keyPropertyNames)
    {
        ArgumentNullException.ThrowIfNull(targetType);
        TargetType = targetType;
    }

    /// <summary>
    ///     Names the key of one side of the join.
    /// </summary>
    /// <param name="side">The side of the join.</param>
    /// <param name="keyPropertyNames">The properties that make up the key.</param>
    public KeySelectorAttribute(JoinInputSide side, params string[] keyPropertyNames)
        : this(keyPropertyNames)
    {
        Side = side;
    }

    private KeySelectorAttribute(string[] keyPropertyNames)
    {
        if (keyPropertyNames is null || keyPropertyNames.Length == 0)
            throw new ArgumentException("At least one key property name must be provided.", nameof(keyPropertyNames));

        KeyPropertyNames = keyPropertyNames;
    }

    /// <summary>
    ///     Gets the type of the input this key is for, or null when <see cref="Side" /> identifies it.
    /// </summary>
    public Type? TargetType { get; }

    /// <summary>
    ///     Gets the side of the join this key is for, or null when <see cref="TargetType" /> identifies it.
    /// </summary>
    public JoinInputSide? Side { get; }

    /// <summary>
    ///     Gets the names of the properties that make up the key.
    /// </summary>
    public IReadOnlyList<string> KeyPropertyNames { get; }
}
