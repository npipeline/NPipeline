namespace NPipeline.Execution.Services;

internal static class TypeNameFormatter
{
    public static string GetAssemblyQualifiedName(Type type) => type.AssemblyQualifiedName ?? type.FullName ?? type.Name;

    /// <summary>Returns the type's name as it is written in C#, for error messages: <c>IJoinNode&lt;Order, Price, Total&gt;</c>.</summary>
    public static string GetDisplayName(Type? type)
    {
        if (type is null)
            return "an unknown type";

        if (!type.IsGenericType)
            return type.Name;

        var name = type.Name;
        var arity = name.IndexOf('`', StringComparison.Ordinal);

        return $"{(arity < 0 ? name : name[..arity])}<{string.Join(", ", type.GetGenericArguments().Select(GetDisplayName))}>";
    }
}
