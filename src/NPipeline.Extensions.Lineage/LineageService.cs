using System.Collections.Concurrent;
using System.Collections.Immutable;
using System.Reflection;
using System.Runtime.CompilerServices;
using NPipeline.Configuration;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Execution.Lineage;
using NPipeline.Graph;
using NPipeline.Graph.PipelineDelegates;
using NPipeline.Pipeline;

namespace NPipeline.Lineage;

/// <summary>
///     Provides services for managing item-level lineage throughout a pipeline execution.
/// </summary>
public sealed class LineageService : ILineage, IMergeLineageModule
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

    private static readonly ConcurrentDictionary<Type, Func<IDataStream, IAsyncEnumerable<object?>, string, Guid, string?, LineageOptions?,
        LineageOutcomeReason, Type?, ILineageSink?, CancellationToken, IDataStream>> WrapMergedOutputDelegates = new();

    private static readonly ConcurrentDictionary<Type, ILineageMapper> MapperInstances = new();

    /// <inheritdoc />
    public bool SupportsItemLevelLineage => true;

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
    public IDataStream WrapNodeOutputFromInputLineage(
        IDataStream output,
        IAsyncEnumerable<object?> inputLineageContext,
        string currentNodeId,
        Guid pipelineId,
        string? pipelineName,
        LineageOptions? options,
        LineageOutcomeReason outcome,
        Type? lineageMapperType = null,
        CancellationToken ct = default) =>
        WrapMergedOutput(output, inputLineageContext, currentNodeId, pipelineId, pipelineName, options, outcome, lineageMapperType, null, ct);

    IDataStream IMergeLineageModule.WrapMergedOutput(IDataStream output, IAsyncEnumerable<object?> inputLineage, string nodeId, Guid pipelineId,
        string? pipelineName, LineageOptions? options, LineageOutcomeReason contributed, Type? lineageMapperType, ILineageSink? sink,
        CancellationToken cancellationToken) =>
        WrapMergedOutput(output, inputLineage, nodeId, pipelineId, pipelineName, options, contributed, lineageMapperType, sink, cancellationToken);

    MergeLineage IMergeLineageModule.BeginMerge(string nodeId, Guid pipelineId, string? pipelineName, LineageOptions? options,
        LineageOutcomeReason contributed, ILineageSink? sink) =>
        new RecordedMergeLineage(new LineageRecorder(nodeId, pipelineId, pipelineName, options, sink), contributed, LineageRecorder.MaxContributors(options));

    private static IDataStream WrapMergedOutput(IDataStream output, IAsyncEnumerable<object?> inputLineage, string nodeId, Guid pipelineId,
        string? pipelineName, LineageOptions? options, LineageOutcomeReason contributed, Type? mapperType, ILineageSink? sink,
        CancellationToken cancellationToken)
    {
        var outType = output.GetDataType();

        var wrap = CollectibleAwareCache.GetOrAdd(WrapMergedOutputDelegates, outType, outType.IsCollectible, static t =>
            CreateGenericDelegate<Func<IDataStream, IAsyncEnumerable<object?>, string, Guid, string?, LineageOptions?, LineageOutcomeReason, Type?,
                ILineageSink?, CancellationToken, IDataStream>>(nameof(WrapMergedOutputGeneric), t));

        return wrap(output, inputLineage, nodeId, pipelineId, pipelineName, options, contributed, mapperType, sink, cancellationToken);
    }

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
            ImmutableArray<string> path = [$"{pipelineId:N}::{nodeId}"];
            long index = 0;

            await foreach (var item in sourcePipe.WithCancellation(cancellationToken).ConfigureAwait(false))
            {
                var correlationId = LineageId.New();

                yield return new LineagePacket<T>(item, correlationId, path)
                {
                    Collect = LineageSampling.IsSampled(correlationId, index++, options),
                };
            }
        }
    }

    private static IDataStream WrapMergedOutputGeneric<T>(IDataStream output, IAsyncEnumerable<object?> inputLineage, string nodeId, Guid pipelineId,
        string? pipelineName, LineageOptions? options, LineageOutcomeReason contributed, Type? mapperType, ILineageSink? sink,
        CancellationToken cancellationToken) =>
        new DataStream<LineagePacket<T>>(
            MapMergedOutput((IAsyncEnumerable<T>)output, inputLineage, new LineageRecorder(nodeId, pipelineId, pipelineName, options, sink), nodeId, options,
                contributed, ResolveMapper(mapperType), cancellationToken),
            $"LineageMapped_{nodeId}");

    /// <summary>
    ///     Maps the outputs of a join or an aggregate that does not report what it made them from.
    /// </summary>
    /// <remarks>
    ///     All that is known is what went in and what came out. A declared mapper says how they relate. Without one, every
    ///     input is taken to be part of every output, unless there are as many of one as of the other.
    /// </remarks>
    private static async IAsyncEnumerable<LineagePacket<TOut>> MapMergedOutput<TOut>(
        IAsyncEnumerable<TOut> output,
        IAsyncEnumerable<object?> inputLineage,
        LineageRecorder recorder,
        string nodeId,
        LineageOptions? options,
        LineageOutcomeReason contributed,
        ILineageMapper? mapper,
        [EnumeratorCancellation] CancellationToken cancellationToken)
    {
        var inputs = new List<object?>();

        await foreach (var input in inputLineage.WithCancellation(cancellationToken).ConfigureAwait(false))
            inputs.Add(input);

        var maxContributors = LineageRecorder.MaxContributors(options);

        // Every output with all of the inputs as its contributors shares the one description of them.
        LineageContributors? allInputs = null;

        if (mapper is null && !ShouldMaterialize(inputs.Count, options))
        {
            await EndInputsAsync(null).ConfigureAwait(false);
            var outputIndex = 0L;

            await foreach (var item in output.WithCancellation(cancellationToken).ConfigureAwait(false))
                yield return recorder.Merge(item, outputIndex++, AllInputs(), contributed);

            yield break;
        }

        var outputs = new List<TOut>();

        await foreach (var item in output.WithCancellation(cancellationToken).ConfigureAwait(false))
            outputs.Add(item);

        var contributorsByOutput = mapper is not null
            ? MapContributors(inputs, outputs, mapper, nodeId)
            : [];

        var outputsByInput = new int[inputs.Count];
        var outputsOfAll = 0;

        for (var i = 0; i < outputs.Count; i++)
        {
            if (ContributorsOf(i) is not { } indices)
            {
                outputsOfAll++;
                continue;
            }

            foreach (var index in indices)
                outputsByInput[index]++;
        }

        for (var i = 0; i < outputsByInput.Length; i++)
            outputsByInput[i] += outputsOfAll;

        await EndInputsAsync(outputsByInput).ConfigureAwait(false);
        var commonCountOfAll = CommonCount(Enumerable.Range(0, inputs.Count), outputsByInput);

        for (var i = 0; i < outputs.Count; i++)
        {
            yield return ContributorsOf(i) is { } indices
                ? recorder.Merge(outputs[i], i, Describe(indices), contributed, emissionCount: CommonCount(indices, outputsByInput))
                : recorder.Merge(outputs[i], i, AllInputs(), contributed, emissionCount: commonCountOfAll);
        }

        // Null when every input is taken to be a contributor.
        int[]? ContributorsOf(int index) => contributorsByOutput.TryGetValue(index, out var mapped)
            ? mapped
            : inputs.Count == outputs.Count
                ? [index]
                : null;

        LineageContributors AllInputs() => allInputs ??= Describe(Enumerable.Range(0, inputs.Count));

        LineageContributors Describe(IEnumerable<int> indices)
        {
            var contributors = new LineageContributors(maxContributors);

            foreach (var index in indices)
                contributors.Add(inputs[index] as ILineageEnvelope, index);

            return contributors;
        }

        async ValueTask EndInputsAsync(int[]? emissionCounts)
        {
            for (var i = 0; i < inputs.Count; i++)
            {
                if (inputs[i] is not ILineageEnvelope input)
                    continue;

                var count = emissionCounts?[i];

                await recorder.EndAsync(input, count == 0
                    ? LineageOutcomeReason.ConsumedWithoutEmission
                    : contributed, null, count, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static bool ShouldMaterialize(int inputCount, LineageOptions? options) =>
        inputCount <= (options?.MaterializationCap is > 0 and var cap
            ? cap
            : SmallMaterializationThreshold);

    private static Dictionary<int, int[]> MapContributors<TOut>(List<object?> inputs, List<TOut> outputs, ILineageMapper mapper, string nodeId)
    {
        var mapping = mapper.MapInputToOutputs([.. inputs.Select(static input => input!)], [.. outputs.Select(static output => (object)output!)],
            new LineageMappingContext(nodeId));

        var contributors = new Dictionary<int, int[]>();

        foreach (var record in mapping.Records)
            contributors[record.OutputIndex] = [.. record.InputIndices.Where(i => i >= 0 && i < inputs.Count).Distinct().Order()];

        return contributors;
    }

    /// <summary>
    ///     How many outputs each of an output's contributors is part of, or null when one number doesn't fit them all.
    /// </summary>
    private static int? CommonCount(IEnumerable<int> contributors, int[] outputsByInput)
    {
        int? common = null;

        foreach (var index in contributors)
        {
            if ((common ??= outputsByInput[index]) != outputsByInput[index])
                return null;
        }

        return common;
    }

    private static ILineageMapper? ResolveMapper(Type? mapperType)
    {
        if (mapperType is null || !typeof(ILineageMapper).IsAssignableFrom(mapperType))
            return null;

        return CollectibleAwareCache.GetOrAdd(MapperInstances, mapperType, mapperType.IsCollectible, static t => (ILineageMapper)Activator.CreateInstance(t)!);
    }
}
