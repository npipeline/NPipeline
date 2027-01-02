using NPipeline.DataFlow.DataStreams;
using NPipeline.Lineage;

namespace NPipeline.Tests.Lineage;

public sealed class NullLineageTests
{
    [Fact]
    public void NullLineage_Instance_IsNotNull()
    {
        Assert.NotNull(NullLineage.Instance);
    }

    [Fact]
    public void NullLineage_WrapSourceStream_ReturnsOriginalStream()
    {
        var service = NullLineage.Instance;
        var source = new DataStream<int>(Array.Empty<int>().ToAsyncEnumerable(), "test");
        var result = service.WrapSourceStream(source, "n1", Guid.NewGuid(), "pipeline", null);
        Assert.Same(source, result);
    }

    [Fact]
    public void NullLineage_WrapNodeOutputFromInputLineage_ReturnsOriginalStream()
    {
        var service = NullLineage.Instance;
        var output = new DataStream<string>(Array.Empty<string>().ToAsyncEnumerable(), "out");
        var context = Array.Empty<object>().ToAsyncEnumerable();
        var result = service.WrapNodeOutputFromInputLineage(output, context, "n1", Guid.NewGuid(), null, null, LineageOutcomeReason.Joined);
        Assert.Same(output, result);
    }
}
