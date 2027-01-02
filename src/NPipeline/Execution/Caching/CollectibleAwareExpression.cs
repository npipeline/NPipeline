using System.Linq.Expressions;
using System.Reflection;

namespace NPipeline.Execution.Caching;

/// <summary>Expressions over user types that don't keep a collectible assembly loaded (see <see cref="CollectibleAwareCache" />).</summary>
internal static class CollectibleAwareExpression
{
    /// <summary>
    ///     Accesses a property or field as its declaring type has it. On .NET 8 and .NET 9, <c>Expression.Property</c> keeps
    ///     the accessors of a type that isn't collectible in a static cache, and an accessor that was found through a
    ///     plugin's derived type refers to that type.
    /// </summary>
    public static MemberExpression Member(Expression instance, MemberInfo member) =>
        Expression.MakeMemberAccess(instance, member.DeclaringType is { } declaring && declaring != member.ReflectedType
            ? declaring.GetMemberWithSameMetadataDefinitionAs(member)
            : member);
}
