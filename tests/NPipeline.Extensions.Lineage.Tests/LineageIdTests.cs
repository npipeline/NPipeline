using AwesomeAssertions;
using NPipeline.Lineage;

namespace NPipeline.Extensions.Lineage.Tests;

public sealed class LineageIdTests
{
    [Fact]
    public void New_AcrossThreads_MakesUniqueVersion4Ids()
    {
        var ids = new Guid[200_000];

        Parallel.For(0, ids.Length, i => ids[i] = LineageId.New());

        ids.Should().OnlyHaveUniqueItems();
        ids.Should().OnlyContain(id => id.Version == 4 && id.Variant >= 8 && id.Variant <= 11);
    }
}
