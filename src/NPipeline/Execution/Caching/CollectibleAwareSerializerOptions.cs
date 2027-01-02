using System.Runtime.CompilerServices;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;

namespace NPipeline.Execution.Caching;

/// <summary>
///     Process-wide JSON options for serializing user types. Options keep the contract of every type they have
///     serialized, so one shared instance would keep a collectible assembly loaded, as a static cache would (see
///     <see cref="CollectibleAwareCache" />). A collectible type gets options of its own, which live as long as the type.
/// </summary>
internal sealed class CollectibleAwareSerializerOptions(JsonSerializerOptions shared)
{
    private readonly ConditionalWeakTable<Type, JsonSerializerOptions> _collectible = new();

    public JsonSerializerOptions For(Type type) =>
        type.IsCollectible
            ? _collectible.GetValue(type, _ => CreateUnshared())
            : shared;

    // Options that compare equal share one contract cache. A resolver of its own keeps this copy from being equal, and
    // the modifier that does nothing makes one without losing what the shared resolver does.
    private JsonSerializerOptions CreateUnshared() =>
        new(shared) { TypeInfoResolver = (shared.TypeInfoResolver ?? new DefaultJsonTypeInfoResolver()).WithAddedModifier(static _ => { }) };
}
