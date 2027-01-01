// ReSharper disable ClassNeverInstantiated.Local

using System.Runtime.CompilerServices;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Order;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution;
using NPipeline.Nodes;
using NPipeline.Pipeline;

namespace NPipeline.Benchmarks.Benchmarks;

[MemoryDiagnoser]
[Orderer(SummaryOrderPolicy.FastestToSlowest)]
[RankColumn]
public class ValueTaskFastPathBenchmarks
{
    private readonly Dictionary<int, string> _cache = [];
    private PipelineRunner _runner = null!;

    [Params(1_000, 10_000, 100_000)]
    public int ItemCount { get; set; }

    [Params(0.1, 0.5, 0.9)] // Cache hit rates
    public double CacheHitRate { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _runner = PipelineRunner.Create();

        // Pre-populate cache with some items
        for (var i = 0; i < ItemCount * CacheHitRate; i++)
        {
            _cache[i] = $"Cached_{i}";
        }
    }

    private PipelineContext NewContext()
    {
        var context = PipelineContext.CreateDefault();
        context.Parameters["count"] = ItemCount;
        context.Parameters["cacheHitRate"] = CacheHitRate;
        return context;
    }

    // ------------------------------------------------------------------------ 
    // 1) Synchronous completion vs async completion
    //
    // TransformAsync returns ValueTask<T> for every node, so there is no longer a Task-based path to compare
    // against. What still matters is whether a transform completes synchronously: that is the case ValueTask
    // makes allocation-free, and the case a transform that awaits unnecessarily gives up.
    // ------------------------------------------------------------------------

    [Benchmark(Baseline = true, Description = "Synchronous ValueTask completion")]
    public async Task ValueTask_SyncCompletion()
    {
        await _runner.RunAsync<SyncCompletionPipeline>(NewContext());
    }

    [Benchmark(Description = "Asynchronous ValueTask completion")]
    public async Task ValueTask_AsyncCompletion()
    {
        await _runner.RunAsync<AsyncCompletionPipeline>(NewContext());
    }

    // ------------------------------------------------------------------------ 
    // 3) Zero allocation verification scenarios
    // ------------------------------------------------------------------------

    [Benchmark(Description = "Zero allocation cache lookup")]
    public async Task ZeroAllocation_CacheLookup()
    {
        await _runner.RunAsync<ZeroAllocationCachePipeline>(NewContext());
    }

    [Benchmark(Description = "Traditional async cache lookup")]
    public async Task Traditional_AsyncCacheLookup()
    {
        await _runner.RunAsync<TraditionalCachePipeline>(NewContext());
    }

    // ------------------------------------------------------------------------ 
    // Pipeline definitions
    // ------------------------------------------------------------------------

    private sealed class SyncCompletionPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder b, PipelineContext c)
        {
            var src = b.AddSource<CacheTestSource, int>("src");
            var t = b.AddTransform<SyncCompletionTransform, int, string>("t");
            var sink = b.AddSink<BlackHoleSink<string>, string>("sink");

            b.Connect(src, t).Connect(t, sink);
        }
    }

    private sealed class AsyncCompletionPipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder b, PipelineContext c)
        {
            var src = b.AddSource<CacheTestSource, int>("src");
            var t = b.AddTransform<AsyncCompletionTransform, int, string>("t");
            var sink = b.AddSink<BlackHoleSink<string>, string>("sink");

            b.Connect(src, t).Connect(t, sink);
        }
    }

    private sealed class ZeroAllocationCachePipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder b, PipelineContext c)
        {
            var src = b.AddSource<CacheTestSource, int>("src");
            var t = b.AddTransform<ZeroAllocationCacheTransform, int, string>("t");
            var sink = b.AddSink<BlackHoleSink<string>, string>("sink");

            b.Connect(src, t).Connect(t, sink);
        }
    }

    private sealed class TraditionalCachePipeline : IPipelineDefinition
    {
        public void Define(PipelineBuilder b, PipelineContext c)
        {
            var src = b.AddSource<CacheTestSource, int>("src");
            var t = b.AddTransform<TraditionalCacheTransform, int, string>("t");
            var sink = b.AddSink<BlackHoleSink<string>, string>("sink");

            b.Connect(src, t).Connect(t, sink);
        }
    }

    // ------------------------------------------------------------------------ 
    // Node implementations
    // ------------------------------------------------------------------------

    private sealed class CacheTestSource : SourceNode<int>
    {
        public override IDataStream<int> OpenStream(PipelineContext context, CancellationToken cancellationToken)
        {
            var count = context.Parameters.TryGetValue("count", out var v)
                ? Convert.ToInt32(v)
                : 0;

            return new DataStream<int>(GenerateItems(count, cancellationToken), "cacheTest");
        }

        private static async IAsyncEnumerable<int> GenerateItems(int count, [EnumeratorCancellation] CancellationToken ct)
        {
            await Task.Yield();

            for (var i = 0; i < count; i++)
            {
                ct.ThrowIfCancellationRequested();
                yield return i;
            }
        }
    }

    private sealed class SyncCompletionTransform : TransformNode<int, string>
    {
        private readonly Dictionary<int, string> _cache = [];

        public override ValueTask<string> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            // Always synchronous completion (cache hit scenario)
            if (_cache.TryGetValue(item, out var cached))
                return new ValueTask<string>(cached);

            var result = $"Sync_{item}";
            _cache[item] = result;
            return new ValueTask<string>(result);
        }
    }

    private sealed class AsyncCompletionTransform : TransformNode<int, string>
    {
        private readonly Dictionary<int, string> _cache = [];

        public override async ValueTask<string> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            // Force asynchronous completion even for cache hits
            if (_cache.TryGetValue(item, out var cached))
            {
                await Task.Yield(); // Force async path
                return cached;
            }

            // Simulate async computation
            await Task.Delay(1, cancellationToken);
            var result = $"Async_{item}";
            _cache[item] = result;
            return result;
        }
    }

    private sealed class ZeroAllocationCacheTransform : TransformNode<int, string>
    {
        // Pre-allocated cache to minimize allocations
        private readonly Dictionary<int, string> _cache = [];

        public override ValueTask<string> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            // Optimized cache lookup with zero allocation for cache hits
            if (_cache.TryGetValue(item, out var cached))
            {
                // Return cached result without any allocation
                return new ValueTask<string>(cached);
            }

            // For cache misses, minimize allocation
            var result = $"ZeroAlloc_{item}";
            _cache[item] = result;
            return new ValueTask<string>(result);
        }
    }

    private sealed class TraditionalCacheTransform : TransformNode<int, string>
    {
        private readonly Dictionary<int, string> _cache = [];

        public override async ValueTask<string> TransformAsync(int item, PipelineContext context, CancellationToken cancellationToken)
        {
            // Traditional async approach with unnecessary allocations
            if (_cache.TryGetValue(item, out var cached))
            {
                // Unnecessary async wrapper for cache hit
                await Task.Yield();
                return cached;
            }

            // Simulate async computation even for simple cache miss
            await Task.Delay(1, cancellationToken);
            var result = $"Traditional_{item}";
            _cache[item] = result;
            return result;
        }
    }

    private sealed class BlackHoleSink<T> : SinkNode<T>
    {
        public override async Task ConsumeAsync(IDataStream<T> input, PipelineContext context, CancellationToken cancellationToken)
        {
            await foreach (var _ in input.WithCancellation(cancellationToken))
            {
                // Discard items
            }
        }
    }
}
