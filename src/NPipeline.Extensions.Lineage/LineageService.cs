using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading.Channels;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Graph;
using NPipeline.Graph.PipelineDelegates;
using NPipeline.Pipeline;

namespace NPipeline.Lineage;

/// <summary>
///     Provides services for managing item-level lineage throughout a pipeline execution.
/// </summary>
public sealed class LineageService : ILineage
{
    private const int SmallMaterializationThreshold = 256;
    private static readonly DefaultLineageAdapterBuilder AdapterBuilder = new();

    private static readonly MethodInfo BuildAdapterGenericMethodDefinition = typeof(DefaultLineageAdapterBuilder)
                                                                                 .GetMethod(nameof(DefaultLineageAdapterBuilder.BuildLineageAdapter),
                                                                                     BindingFlags.Public | BindingFlags.Instance)
                                                                             ?? throw new InvalidOperationException(
                                                                                 "Method 'BuildLineageAdapter' not found on DefaultLineageAdapterBuilder.");

    private static readonly MethodInfo BuildSinkUnwrapGenericMethodDefinition = typeof(DefaultLineageAdapterBuilder)
                                                                                    .GetMethod(
                                                                                        nameof(DefaultLineageAdapterBuilder.BuildSinkLineageUnwrapDelegate),
                                                                                        BindingFlags.Public | BindingFlags.Instance)
                                                                                ?? throw new InvalidOperationException(
                                                                                    "Method 'BuildSinkLineageUnwrapDelegate' not found on DefaultLineageAdapterBuilder.");

    private static readonly ConcurrentDictionary<Type, Func<IDataStream, string, Guid, string?, LineageOptions?, IDataStream>> WrapSourceDelegates = new();

    private static readonly ConcurrentDictionary<Type, Func<object, string, Guid, string?, LineageOptions?, LineageOutcomeReason, CancellationToken, object>>
        WrapJoinOutputsDelegates = new();

    private static readonly ConcurrentDictionary<Type, Func<object, IAsyncEnumerable<object?>, string, Guid, string?, LineageOptions?,
        LineageOutcomeReason, Type?, CancellationToken, object>> WrapNodeOutputsFromInputDelegates = new();

    private static readonly ConcurrentDictionary<Type, Func<IEnumerable, object>> EnumerableToAsyncDelegates = new();
    private static readonly ConcurrentDictionary<Type, ILineageMapper> MapperInstances = new();

    /// <inheritdoc />
    public bool SupportsItemLevelLineage => true;

    /// <inheritdoc />
    public LineageAdapterDelegate? BuildLineageAdapter<TIn, TOut>(Type? lineageMapperType)
        => AdapterBuilder.BuildLineageAdapter<TIn, TOut>(lineageMapperType);

    /// <inheritdoc />
    public SinkLineageUnwrapDelegate? BuildSinkLineageUnwrapDelegate<TIn>()
        => AdapterBuilder.BuildSinkLineageUnwrapDelegate<TIn>();

    /// <inheritdoc />
    public LineageAdapterDelegate? BuildLineageAdapter(Type? inType, Type? outType, Type? lineageMapperType)
    {
        if (inType is null || outType is null)
            return null;

        var genericMethod = BuildAdapterGenericMethodDefinition.MakeGenericMethod(inType, outType);
        var result = genericMethod.Invoke(AdapterBuilder, [lineageMapperType]);
        return result as LineageAdapterDelegate;
    }

    /// <inheritdoc />
    public SinkLineageUnwrapDelegate? BuildSinkLineageUnwrap(Type? inType)
    {
        if (inType is null)
            return null;

        var genericMethod = BuildSinkUnwrapGenericMethodDefinition.MakeGenericMethod(inType);
        var result = genericMethod.Invoke(AdapterBuilder, []);
        return result as SinkLineageUnwrapDelegate;
    }

    /// <inheritdoc />
    public async Task RecordPipelineAsync(Type definitionType, PipelineGraph graph, PipelineContext context,
        IPipelineLineageSink? pipelineLineageSink)
    {
        ArgumentNullException.ThrowIfNull(definitionType);
        ArgumentNullException.ThrowIfNull(graph);
        ArgumentNullException.ThrowIfNull(context);

        // Not gated on ItemLevelLineageEnabled: a PipelineLineageReport describes the graph (nodes, edges and
        // declared types), not individual items, so registering a pipeline lineage sink is enough on its own.
        if (pipelineLineageSink is null)
            return;

        var runId = context.RunIdentity.RunId == Guid.Empty
            ? Guid.NewGuid()
            : context.RunIdentity.RunId;

        var lineageFactory = context.Lineage.LineageFactory;
        var report = lineageFactory.CreateLineageReport(definitionType.Name, context.RunIdentity.PipelineId, graph, runId);

        // Core's DefaultLineageFactory (used when there is no DI container) can't build reports because the generator
        // lives in this package. Generate here instead, so a non-DI run still reports. Any other factory's null is
        // taken as a deliberate "no report".
        if (report is null && lineageFactory is DefaultLineageFactory)
            report = LineageGenerator.Generate(definitionType.Name, context.RunIdentity.PipelineId, graph, runId);

        if (report is null)
            return;

        await pipelineLineageSink.RecordAsync(report, context.CancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public IDataStream WrapSourceStream(IDataStream sourcePipe, string nodeId, Guid pipelineId, string? pipelineName, LineageOptions? options)
    {
        var dataType = sourcePipe.GetDataType();
        var del = CollectibleAwareCache.GetOrAdd(WrapSourceDelegates, dataType, dataType.IsCollectible, static t => BuildWrapSourceDelegate(t));
        return del(sourcePipe, nodeId, pipelineId, pipelineName, options);
    }

    /// <inheritdoc />
    public async IAsyncEnumerable<object> UnwrapLineageStream(IAsyncEnumerable<object?> source, [EnumeratorCancellation] CancellationToken ct = default)
    {
        await foreach (var item in source.WithCancellation(ct).ConfigureAwait(false))
        {
            if (item is null)
            {
                yield return null!;

                continue;
            }

            yield return UnwrapIfLineage(item);
        }
    }

    /// <inheritdoc />
    public (IDataStream unwrappedInput, IAsyncEnumerable<object?> inputLineageContext) PrepareInputWithLineageContext(
        IDataStream source,
        CancellationToken ct = default)
    {
        var dataChannel = Channel.CreateUnbounded<object?>(new UnboundedChannelOptions { SingleWriter = true });
        var contextChannel = Channel.CreateUnbounded<object?>(new UnboundedChannelOptions { SingleWriter = true });

        _ = PumpInputWithLineageContextAsync(source.ToAsyncEnumerable(ct), dataChannel.Writer, contextChannel.Writer, ct);

        IDataStream unwrapped = new DataStream<object?>(dataChannel.Reader.ReadAllAsync(ct), $"Unwrapped_{source.StreamName}");
        return (unwrapped, contextChannel.Reader.ReadAllAsync(ct));
    }

    /// <inheritdoc />
    public IDataStream WrapNodeOutput(IDataStream output, string currentNodeId, Guid pipelineId, string? pipelineName, LineageOptions? options,
        LineageOutcomeReason outcome, CancellationToken ct = default)
    {
        var outType = output.GetDataType();

        if (output is IForwardOnlyDataStream)
        {
            var wrapDel = CollectibleAwareCache.GetOrAdd(WrapJoinOutputsDelegates, outType, outType.IsCollectible, static t => BuildWrapJoinOutputsDelegate(t));

            var rawAsync = output.ToAsyncEnumerable(ct);

            var castMethod =
                typeof(LineageService).GetMethod(nameof(CastAsyncEnumerable), BindingFlags.NonPublic | BindingFlags.Static)!.MakeGenericMethod(outType);

            var typedAsync = castMethod.Invoke(null, [rawAsync])!;
            var wrappedStream = wrapDel(typedAsync, currentNodeId, pipelineId, pipelineName, options, outcome, ct);
            var lineagePipeType = typeof(DataStream<>).MakeGenericType(typeof(LineagePacket<>).MakeGenericType(outType));
            return (IDataStream)Activator.CreateInstance(lineagePipeType, wrappedStream, $"LineageWrapped_{currentNodeId}")!;
        }

        var enumerableData = ExtractDataFromPipe(output);

        var toAsyncDel = CollectibleAwareCache.GetOrAdd(EnumerableToAsyncDelegates, outType, outType.IsCollectible, static t => BuildEnumerableToAsyncDelegate(t));
        var asyncEnumerable = toAsyncDel(enumerableData);

        var wrapDelegate = CollectibleAwareCache.GetOrAdd(WrapJoinOutputsDelegates, outType, outType.IsCollectible, static t => BuildWrapJoinOutputsDelegate(t));
        var wrappedAsync = wrapDelegate(asyncEnumerable, currentNodeId, pipelineId, pipelineName, options, outcome, ct);
        var pipeType = typeof(DataStream<>).MakeGenericType(typeof(LineagePacket<>).MakeGenericType(outType));
        return (IDataStream)Activator.CreateInstance(pipeType, wrappedAsync, $"LineageWrapped_{currentNodeId}")!;
    }

    /// <inheritdoc />
    public IDataStream WrapNodeOutputFromInputLineage(
        IDataStream output,
        IAsyncEnumerable<object?> inputLineageContext,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        Type? lineageMapperType = null,
        CancellationToken ct = default)
    {
        var outType = output.GetDataType();
        var wrapDel = CollectibleAwareCache.GetOrAdd(WrapNodeOutputsFromInputDelegates, outType, outType.IsCollectible, static t => BuildWrapNodeOutputFromInputDelegate(t));

        var rawAsync = output.ToAsyncEnumerable(ct);

        var castMethod =
            typeof(LineageService).GetMethod(nameof(CastAsyncEnumerable), BindingFlags.NonPublic | BindingFlags.Static)!.MakeGenericMethod(outType);

        var typedAsync = castMethod.Invoke(null, [rawAsync])!;

        var wrappedStream = wrapDel(typedAsync, inputLineageContext, currentNodeId, pipelineId, pipelineName, options, outcome, lineageMapperType, ct);
        var lineagePipeType = typeof(DataStream<>).MakeGenericType(typeof(LineagePacket<>).MakeGenericType(outType));
        return (IDataStream)Activator.CreateInstance(lineagePipeType, wrappedStream, $"LineageMapped_{currentNodeId}")!;
    }

    private static async Task PumpInputWithLineageContextAsync(
        IAsyncEnumerable<object?> source,
        ChannelWriter<object?> dataWriter,
        ChannelWriter<object?> contextWriter,
        CancellationToken ct)
    {
        try
        {
            await foreach (var item in source.WithCancellation(ct).ConfigureAwait(false))
            {
                if (item is ILineageEnvelope envelope)
                {
                    await contextWriter.WriteAsync(item, ct).ConfigureAwait(false);
                    await dataWriter.WriteAsync(envelope.Data, ct).ConfigureAwait(false);
                    continue;
                }

                await contextWriter.WriteAsync(new RawInputContext(item), ct).ConfigureAwait(false);
                await dataWriter.WriteAsync(item, ct).ConfigureAwait(false);
            }

            contextWriter.TryComplete();
            dataWriter.TryComplete();
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            contextWriter.TryComplete();
            dataWriter.TryComplete();
        }
        catch (Exception ex)
        {
            contextWriter.TryComplete(ex);
            dataWriter.TryComplete(ex);
        }
    }

    private static IAsyncEnumerable<T> CastAsyncEnumerable<T>(IAsyncEnumerable<object?> source)
    {
        return CastImpl();

        async IAsyncEnumerable<T> CastImpl([EnumeratorCancellation] CancellationToken ct = default)
        {
            await foreach (var obj in source.WithCancellation(ct).ConfigureAwait(false))
            {
                if (obj is T t)
                    yield return t;
                else
                    yield return (T)obj!;
            }
        }
    }

    private static object UnwrapIfLineage(object item) =>
        item is ILineageEnvelope env
            ? env.Data!
            : item;

    private static TDelegate CreateGenericDelegate<TDelegate>(string methodName, Type dataType)
        where TDelegate : Delegate =>
        typeof(LineageService).GetMethod(methodName, BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(dataType)
            .CreateDelegate<TDelegate>();

    private static Func<IDataStream, string, Guid, string?, LineageOptions?, IDataStream> BuildWrapSourceDelegate(Type dataType) =>
        CreateGenericDelegate<Func<IDataStream, string, Guid, string?, LineageOptions?, IDataStream>>(nameof(WrapUntypedSourceStream), dataType);

    private static IDataStream WrapUntypedSourceStream<T>(IDataStream sourcePipe, string nodeId, Guid pipelineId, string? pipelineName,
        LineageOptions? options) => WrapSourceStreamGeneric((IDataStream<T>)sourcePipe, nodeId, pipelineId, pipelineName, options);

    private static DataStream<LineagePacket<T>> WrapSourceStreamGeneric<T>(IDataStream<T> sourcePipe, string nodeId, Guid pipelineId,
        string? pipelineName, LineageOptions? options)
    {
        return new DataStream<LineagePacket<T>>(WrapStream(CancellationToken.None), $"LineageWrapped_{sourcePipe.StreamName}");

        async IAsyncEnumerable<LineagePacket<T>> WrapStream([EnumeratorCancellation] CancellationToken cancellationToken)
        {
            await foreach (var item in sourcePipe.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                var correlationId = Guid.NewGuid();
                var collect = ShouldCollect(correlationId, options);

                yield return new LineagePacket<T>(item, correlationId, [$"{pipelineId:N}::{nodeId}"])
                {
                    Collect = collect,
                };
            }
        }
    }

    private static bool ShouldCollect(Guid correlationId, LineageOptions? options) => LineageSampling.IsSampled(correlationId, options);

    private static Func<object, string, Guid, string?, LineageOptions?, LineageOutcomeReason, CancellationToken, object> BuildWrapJoinOutputsDelegate(
        Type outType) =>
        CreateGenericDelegate<Func<object, string, Guid, string?, LineageOptions?, LineageOutcomeReason, CancellationToken, object>>(
            nameof(WrapUntypedJoinOutputs), outType);

    private static object WrapUntypedJoinOutputs<T>(object output, string nodeId, Guid pipelineId, string? pipelineName, LineageOptions? options,
        LineageOutcomeReason outcome, CancellationToken ct) =>
        WrapJoinOutputsGeneric((IAsyncEnumerable<T>)output, nodeId, pipelineId, pipelineName, options, outcome, ct);

    private static Func<object, IAsyncEnumerable<object?>, string, Guid, string?, LineageOptions?, LineageOutcomeReason, Type?, CancellationToken, object>
        BuildWrapNodeOutputFromInputDelegate(Type outType) =>
        CreateGenericDelegate<Func<object, IAsyncEnumerable<object?>, string, Guid, string?, LineageOptions?, LineageOutcomeReason, Type?,
            CancellationToken, object>>(nameof(WrapUntypedNodeOutputsFromInputLineage), outType);

    private static object WrapUntypedNodeOutputsFromInputLineage<T>(object output, IAsyncEnumerable<object?> inputLineageContext, string nodeId,
        Guid pipelineId, string? pipelineName, LineageOptions? options, LineageOutcomeReason outcome, Type? mapperType, CancellationToken ct) =>
        WrapNodeOutputsFromInputLineageGeneric((IAsyncEnumerable<T>)output, inputLineageContext, nodeId, pipelineId, pipelineName, options, outcome,
            mapperType, ct);

    private static async IAsyncEnumerable<LineagePacket<TOut>> WrapNodeOutputsFromInputLineageGeneric<TOut>(
        IAsyncEnumerable<TOut> output,
        IAsyncEnumerable<object?> inputLineageContext,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        Type? mapperType,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        var inputEntries = new List<InputLineageEntry>();

        await foreach (var inputContext in inputLineageContext.WithCancellation(ct).ConfigureAwait(false))
        {
            inputEntries.Add(ToInputLineageEntry(inputContext));
        }

        var mapper = ResolveMapper(mapperType);
        var shouldMaterializeOutputs = mapper is not null || ShouldMaterializeJoinAggregate(inputEntries.Count, outcome, options);

        if (shouldMaterializeOutputs)
        {
            var outputs = new List<TOut>();

            await foreach (var item in output.WithCancellation(ct).ConfigureAwait(false))
            {
                outputs.Add(item);
            }

            var mapperRecords = mapper is null
                ? null
                : BuildMapperRecords(inputEntries, outputs, mapper, currentNodeId);

            foreach (var packet in MapMaterializedNodeOutputs(inputEntries, outputs, mapperRecords, currentNodeId, pipelineId, pipelineName, options,
                         outcome))
            {
                yield return packet;
            }

            yield break;
        }

        var contributorCount = inputEntries.Count;

        int[] representativeIndices = contributorCount > 0
            ? [0]
            : [];

        await foreach (var outputItem in output.WithCancellation(ct).ConfigureAwait(false))
        {
            var packet = BuildPacketFromContributors(outputItem, inputEntries, representativeIndices, contributorCount, currentNodeId, pipelineId,
                pipelineName, options, outcome, null);

            yield return packet;
        }
    }

    private static bool ShouldMaterializeJoinAggregate(int inputCount, LineageOutcomeReason outcome, LineageOptions? options)
    {
        if (outcome is not LineageOutcomeReason.Joined and not LineageOutcomeReason.Aggregated)
            return false;

        var cap = options?.MaterializationCap;

        return cap is > 0
            ? inputCount <= cap.Value
            : inputCount <= SmallMaterializationThreshold;
    }

    private static Dictionary<int, int[]> BuildMapperRecords<TOut>(
        IReadOnlyList<InputLineageEntry> inputs,
        IReadOnlyList<TOut> outputs,
        ILineageMapper mapper,
        string nodeId)
    {
        List<object> mapperInputs = [];

        foreach (var input in inputs)
        {
            mapperInputs.Add((input.OriginalPacket ?? input.Data)!);
        }

        List<object> mapperOutputs = [];

        foreach (var output in outputs)
        {
            mapperOutputs.Add(output!);
        }

        var mapping = mapper.MapInputToOutputs(mapperInputs, mapperOutputs, new LineageMappingContext(nodeId));
        var records = new Dictionary<int, int[]>();

        foreach (var record in mapping.Records)
        {
            var normalized = record.InputIndices
                .Where(i => i >= 0 && i < inputs.Count)
                .Distinct()
                .OrderBy(i => i)
                .ToArray();

            records[record.OutputIndex] = normalized;
        }

        return records;
    }

    private static IEnumerable<LineagePacket<TOut>> MapMaterializedNodeOutputs<TOut>(
        IReadOnlyList<InputLineageEntry> inputs,
        IReadOnlyList<TOut> outputs,
        IReadOnlyDictionary<int, int[]>? mapperRecords,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome)
    {
        var inputCount = inputs.Count;
        var outputCount = outputs.Count;

        var allInputIndices = inputCount > 0
            ? Enumerable.Range(0, inputCount).ToArray()
            : [];

        var contributorByOutput = new (int[] ContributorIndices, int ContributorCount)[outputCount];
        var outputCountByInput = new Dictionary<int, int>();

        for (var outputIndex = 0; outputIndex < outputCount; outputIndex++)
        {
            int[] contributorIndices;
            int contributorCount;

            if (mapperRecords is not null && mapperRecords.TryGetValue(outputIndex, out var mapped))
            {
                contributorIndices = mapped;
                contributorCount = mapped.Length;
            }
            else if (inputCount > 0 && inputCount == outputCount)
            {
                contributorIndices = [outputIndex];
                contributorCount = 1;
            }
            else if (inputCount > 0)
            {
                contributorIndices = allInputIndices;
                contributorCount = inputCount;
            }
            else
            {
                contributorIndices = [];
                contributorCount = 0;
            }

            contributorByOutput[outputIndex] = (contributorIndices, contributorCount);

            foreach (var contributorIndex in contributorIndices)
            {
                if (contributorIndex < 0 || contributorIndex >= inputCount)
                    continue;

                outputCountByInput[contributorIndex] = outputCountByInput.TryGetValue(contributorIndex, out var count)
                    ? count + 1
                    : 1;
            }
        }

        for (var outputIndex = 0; outputIndex < outputCount; outputIndex++)
        {
            var (contributorIndices, contributorCount) = contributorByOutput[outputIndex];
            var outputEmissionCount = ResolveOutputEmissionCount(contributorIndices, outputCountByInput, inputCount);

            yield return BuildPacketFromContributors(outputs[outputIndex], inputs, contributorIndices, contributorCount, currentNodeId, pipelineId,
                pipelineName, options, outcome, outputEmissionCount);
        }
    }

    private static int? ResolveOutputEmissionCount(
        IReadOnlyList<int> contributorIndices,
        IReadOnlyDictionary<int, int> outputCountByInput,
        int inputCount)
    {
        if (contributorIndices.Count == 0)
            return null;

        int? resolved = null;

        foreach (var contributorIndex in contributorIndices)
        {
            if (contributorIndex < 0 || contributorIndex >= inputCount)
                continue;

            if (!outputCountByInput.TryGetValue(contributorIndex, out var contributorOutputCount))
                continue;

            if (resolved is null)
            {
                resolved = contributorOutputCount;
                continue;
            }

            if (resolved.Value != contributorOutputCount)
            {
                // A single scalar cannot represent conflicting fan-out counts across contributors.
                return null;
            }
        }

        return resolved;
    }

    private static LineagePacket<TOut> BuildPacketFromContributors<TOut>(
        TOut outputData,
        IReadOnlyList<InputLineageEntry> inputs,
        IReadOnlyList<int> contributorIndices,
        int contributorCount,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        int? outputEmissionCount)
    {
        if (contributorIndices.Count == 0 || contributorCount <= 0)
            return CreateFreshPacket(outputData, currentNodeId, pipelineId, pipelineName, options, outcome, 0, null, outputEmissionCount);

        List<InputLineageEntry> lineageContributors = [];

        foreach (var contributorIndex in contributorIndices)
        {
            if (contributorIndex < 0 || contributorIndex >= inputs.Count)
                continue;

            var entry = inputs[contributorIndex];

            if (entry.HasLineage)
                lineageContributors.Add(entry);
        }

        if (lineageContributors.Count == 0)
        {
            return CreateFreshPacket(outputData, currentNodeId, pipelineId, pipelineName, options, outcome, contributorCount, contributorIndices,
                outputEmissionCount);
        }

        var representative = lineageContributors[0];
        var traversalPath = MergeTraversalPath(lineageContributors).Add(QualifyNodeId(currentNodeId, pipelineId));

        var lineageRecords = representative.LineageRecords;

        IReadOnlyList<Guid>? contributorCorrelationIds = null;

        if (options?.IncludeContributorCorrelationIds == true && contributorIndices.Count > 0)
        {
            contributorCorrelationIds = contributorIndices
                .Where(index => index >= 0 && index < inputs.Count)
                .Select(index => inputs[index].CorrelationId)
                .Distinct()
                .OrderBy(static id => id)
                .ToArray();
        }

        if (representative.Collect)
        {
            lineageRecords = AppendOutcomeHop(
                lineageRecords,
                representative.CorrelationId,
                traversalPath,
                currentNodeId,
                pipelineId,
                pipelineName,
                options,
                outcome,
                contributorCount,
                contributorIndices,
                contributorCorrelationIds,
                outputEmissionCount,
                representative.Data,
                outputData);
        }

        return new LineagePacket<TOut>(outputData!, representative.CorrelationId, traversalPath)
        {
            Collect = representative.Collect,
            LineageRecords = lineageRecords,
        };
    }

    private static LineagePacket<TOut> CreateFreshPacket<TOut>(
        TOut outputData,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        int contributorCount,
        IReadOnlyList<int>? contributorIndices,
        int? outputEmissionCount)
    {
        var correlationId = Guid.NewGuid();
        var collect = ShouldCollect(correlationId, options);
        var traversalPath = ImmutableArray.Create(QualifyNodeId(currentNodeId, pipelineId));

        var lineageRecords = ImmutableArray<LineageRecord>.Empty;

        if (collect)
        {
            lineageRecords = AppendOutcomeHop(
                lineageRecords,
                correlationId,
                traversalPath,
                currentNodeId,
                pipelineId,
                pipelineName,
                options,
                outcome,
                contributorCount,
                contributorIndices,
                null,
                outputEmissionCount,
                null,
                outputData);
        }

        return new LineagePacket<TOut>(outputData!, correlationId, traversalPath)
        {
            Collect = collect,
            LineageRecords = lineageRecords,
        };
    }

    private static ImmutableArray<LineageRecord> AppendOutcomeHop(
        ImmutableArray<LineageRecord> existing,
        Guid correlationId,
        IReadOnlyList<string> traversalPath,
        string nodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        int contributorCount,
        IReadOnlyList<int>? contributorIndices,
        IReadOnlyList<Guid>? contributorCorrelationIds,
        int? outputEmissionCount,
        object? inputSnapshot,
        object? outputSnapshot)
    {
        var cap = options is not null && options.MaxHopRecordsPerItem > 0
            ? options.MaxHopRecordsPerItem
            : int.MaxValue;

        if (existing.Length >= cap)
            return existing;

        var truncated = existing.Length + 1 >= cap;

        var cardinality = contributorCount switch
        {
            <= 0 => ObservedCardinality.Zero,
            1 => ObservedCardinality.One,
            _ => ObservedCardinality.Many,
        };

        int? contributorField = options?.CaptureObservedCardinality == false
            ? null
            : contributorCount;

        var outputEmissionField = options?.CaptureObservedCardinality == false
            ? null
            : outputEmissionCount;

        var ancestryField = options?.CaptureAncestryMapping == true
            ? contributorIndices
            : null;

        var record = new LineageRecord(
            correlationId,
            nodeId,
            pipelineId,
            outcome,
            false,
            traversalPath,
            pipelineName,
            DateTimeOffset.UtcNow,
            null,
            contributorCorrelationIds,
            ancestryField,
            contributorField,
            outputEmissionField,
            cardinality,
            SnapshotValue(inputSnapshot, options),
            SnapshotValue(outputSnapshot, options),
            options?.RedactData == true
                ? null
                : outputSnapshot ?? inputSnapshot)
        {
            Truncated = truncated,
        }.Normalize();

        return existing.Add(record);
    }

    private static ImmutableArray<string> MergeTraversalPath(IReadOnlyList<InputLineageEntry> contributors)
    {
        var first = contributors[0].TraversalPath;

        if (contributors.Count == 1)
            return first;

        // Appending to the ImmutableArray directly would copy the whole array per segment, so the merge
        // accumulates in a builder and freezes once.
        var seen = new HashSet<string>(first, StringComparer.Ordinal);
        var merged = ImmutableArray.CreateBuilder<string>(first.Length);
        merged.AddRange(first);

        for (var i = 1; i < contributors.Count; i++)
        {
            foreach (var segment in contributors[i].TraversalPath)
            {
                if (seen.Add(segment))
                    merged.Add(segment);
            }
        }

        return merged.DrainToImmutable();
    }

    private static string QualifyNodeId(string nodeId, Guid pipelineId) => $"{pipelineId:N}::{nodeId}";

    private static InputLineageEntry ToInputLineageEntry(object? context)
    {
        if (context is ILineageEnvelope envelope)
        {
            return new InputLineageEntry(
                envelope.Data,
                envelope.CorrelationId,
                envelope.TraversalPath,
                envelope.LineageRecords,
                envelope.Collect,
                true,
                context);
        }

        if (context is RawInputContext raw)
            return new InputLineageEntry(raw.Data, Guid.Empty, [], [], true, false, null);

        return new InputLineageEntry(context, Guid.Empty, [], [], true, false, null);
    }

    private static ILineageMapper? ResolveMapper(Type? mapperType)
    {
        if (mapperType is null || !typeof(ILineageMapper).IsAssignableFrom(mapperType))
            return null;

        return CollectibleAwareCache.GetOrAdd(MapperInstances, mapperType, mapperType.IsCollectible, static t => (ILineageMapper)Activator.CreateInstance(t)!);
    }

    private static async IAsyncEnumerable<LineagePacket<T>> WrapJoinOutputsGeneric<T>(
        IAsyncEnumerable<T> output,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        await foreach (var item in output.WithCancellation(ct).ConfigureAwait(false))
        {
            var correlationId = Guid.NewGuid();
            var collect = ShouldCollect(correlationId, options);
            var traversalPath = ImmutableArray.Create(QualifyNodeId(currentNodeId, pipelineId));
            var lineageRecords = ImmutableArray<LineageRecord>.Empty;

            if (collect)
            {
                var cap = options != null && options.MaxHopRecordsPerItem > 0
                    ? options.MaxHopRecordsPerItem
                    : int.MaxValue;

                if (cap > 0)
                {
                    var seed = new LineageRecord(
                        correlationId,
                        currentNodeId,
                        pipelineId,
                        outcome,
                        false,
                        traversalPath,
                        pipelineName,
                        DateTimeOffset.UtcNow,
                        null,
                        null,
                        null,
                        null,
                        null,
                        ObservedCardinality.Unknown,
                        null,
                        SnapshotValue(item, options),
                        options?.RedactData == true
                            ? null
                            : item).Normalize();

                    lineageRecords = lineageRecords.Add(seed);
                }
            }

            yield return new LineagePacket<T>(item!, correlationId, traversalPath)
            {
                Collect = collect,
                LineageRecords = lineageRecords,
            };
        }
    }

    private static object? SnapshotValue(object? value, LineageOptions? options) => LineageMappingStrategyBase.SnapshotValue(value, options);

    private static IEnumerable ExtractDataFromPipe(IDataStream pipe)
    {
        return pipe switch
        {
            var listPipe when listPipe.GetType().IsGenericType &&
                              listPipe.GetType().GetGenericTypeDefinition() == typeof(InMemoryDataStream<>) =>
                listPipe.GetType().GetProperty("Items")?.GetValue(listPipe) as IEnumerable ??
                throw new InvalidOperationException("Failed to extract Items from InMemoryDataStream"),

            _ => MaterializePipeData(pipe),
        };
    }

    private static List<object?> MaterializePipeData(IDataStream pipe)
    {
        var asyncEnum = pipe.ToAsyncEnumerable(CancellationToken.None);
        var list = new List<object?>();

        var task = Task.Run(async () =>
        {
            await foreach (var item in asyncEnum.WithCancellation(CancellationToken.None).ConfigureAwait(false))
            {
                list.Add(item);
            }
        });

        task.GetAwaiter().GetResult();

        return list;
    }

    private static Func<IEnumerable, object> BuildEnumerableToAsyncDelegate(Type t) =>
        CreateGenericDelegate<Func<IEnumerable, object>>(nameof(UntypedEnumerableToAsync), t);

    private static object UntypedEnumerableToAsync<T>(IEnumerable source) => EnumerableToAsync<T>(source);

    private static async IAsyncEnumerable<T> EnumerableToAsync<T>(
        IEnumerable source,
        [EnumeratorCancellation] CancellationToken ct = default)
    {
        foreach (var item in source)
        {
            ct.ThrowIfCancellationRequested();

            if (item is T t)
                yield return t;
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }

    private sealed record RawInputContext(object? Data);

    private sealed record InputLineageEntry(
        object? Data,
        Guid CorrelationId,
        ImmutableArray<string> TraversalPath,
        ImmutableArray<LineageRecord> LineageRecords,
        bool Collect,
        bool HasLineage,
        object? OriginalPacket);
}
