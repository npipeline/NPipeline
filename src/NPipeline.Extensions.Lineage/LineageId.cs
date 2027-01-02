namespace NPipeline.Lineage;

/// <summary>
///     Makes correlation ids.
/// </summary>
internal static class LineageId
{
    /// <summary>
    ///     Makes a random (version 4) id.
    /// </summary>
    /// <remarks>
    ///     <see cref="Guid.NewGuid" /> asks the operating system for cryptographic randomness, which costs several hundred
    ///     nanoseconds on some platforms. A correlation id is made for every item and has to be unique, not secret, so this
    ///     uses <see cref="Random.Shared" /> instead. That is seeded with 256 random bits for each thread.
    /// </remarks>
    public static Guid New()
    {
        Span<byte> bytes = stackalloc byte[16];
        Random.Shared.NextBytes(bytes);
        bytes[7] = (byte)((bytes[7] & 0x0F) | 0x40);
        bytes[8] = (byte)((bytes[8] & 0x3F) | 0x80);

        return new Guid(bytes);
    }
}
