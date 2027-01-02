using System.Collections.Concurrent;
using System.Reflection;
using NPipeline.DataFlow;
using NPipeline.DataFlow.DataStreams;
using NPipeline.Execution.Caching;
using NPipeline.Graph;
using NPipeline.Nodes;

namespace NPipeline.Execution.Services;

/// <summary>
///     Service for merging data pipes using appropriate strategies.
/// </summary>
public sealed class PipeMergeService(IMergeStrategySelector strategySelector) : IPipeMergeService
{
    // The strategy selector is a parameter of the delegate, so the cache never holds a scoped instance.
    private static readonly ConcurrentDictionary<Type,
        Func<IMergeStrategySelector, IEnumerable<IDataStream>, MergeType, int?, CancellationToken, IDataStream>> MergeDelegateCache = new();

    private static readonly MethodInfo MergeTypedGenericMethod = typeof(PipeMergeService)
        .GetMethod(nameof(MergeTyped), BindingFlags.NonPublic | BindingFlags.Static)!;

    /// <inheritdoc />
    /// <remarks>
    ///     Argument errors throw at once. Every other failure, such as a missing input or mismatched input types, is
    ///     returned as a faulted task, as an asynchronous method would report it.
    /// </remarks>
    public Task<IDataStream> MergeAsync(
        NodeDefinition nodeDef,
        INode nodeInstance,
        IEnumerable<IDataStream> inputPipes,
        int? mergeCapacity,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(nodeDef);
        ArgumentNullException.ThrowIfNull(inputPipes);

        try
        {
            return Merge(nodeDef, nodeInstance, inputPipes, mergeCapacity, cancellationToken);
        }
        catch (Exception ex)
        {
            return Task.FromException<IDataStream>(ex);
        }
    }

    private Task<IDataStream> Merge(
        NodeDefinition nodeDef,
        INode nodeInstance,
        IEnumerable<IDataStream> inputPipes,
        int? mergeCapacity,
        CancellationToken cancellationToken)
    {
        var materializedInputPipes = inputPipes as IReadOnlyList<IDataStream> ?? inputPipes.ToList();

        if (materializedInputPipes.Count == 0)
            throw new InvalidOperationException(ErrorMessages.NodeMissingInputConnection(nodeDef.Id, nodeDef.Name, nodeDef.Kind.ToString()));

        // Special-case join nodes: they intentionally accept heterogeneous input types (the two sides of the join)
        // so we must not filter by nodeDef.InputType (which reflects only the first input's type). Their two inputs
        // must be read concurrently, or an unbounded live input starves the other side.
        if (nodeDef.Kind == NodeKind.Join)
        {
            var sources = new IAsyncEnumerable<object?>[materializedInputPipes.Count];
            for (var i = 0; i < sources.Length; i++)
                sources[i] = materializedInputPipes[i].ToAsyncEnumerable(cancellationToken);

            return Task.FromResult<IDataStream>(
                new DataStream<object?>(StreamInterleaver.Interleave(sources, mergeCapacity, cancellationToken), $"JoinMerge_{nodeDef.Id}"));
        }

        // Check for custom merge first
        if (nodeDef.HasCustomMerge && nodeDef.CustomMerge is not null)
            return nodeDef.CustomMerge(nodeInstance, materializedInputPipes, cancellationToken);

        // Use the effective runtime stream item type so lineage-wrapped streams merge correctly.
        var dataType = ResolveMergeDataType(nodeDef, materializedInputPipes);
        var mergeType = nodeDef.MergeStrategy ?? MergeType.Interleave;

        var merge = CollectibleAwareCache.GetOrAdd(MergeDelegateCache, dataType, dataType.IsCollectible,
            static type => MergeTypedGenericMethod.MakeGenericMethod(type)
                .CreateDelegate<Func<IMergeStrategySelector, IEnumerable<IDataStream>, MergeType, int?, CancellationToken, IDataStream>>());

        return Task.FromResult(merge(strategySelector, materializedInputPipes, mergeType, mergeCapacity, cancellationToken));
    }

    private static Type ResolveMergeDataType(NodeDefinition nodeDef, IReadOnlyList<IDataStream> inputPipes)
    {
        var distinctRuntimeTypes = inputPipes
            .Select(static pipe => pipe.GetDataType())
            .Distinct()
            .ToArray();

        if (distinctRuntimeTypes.Length != 1)
        {
            var formattedTypes = string.Join(", ", distinctRuntimeTypes.Select(TypeNameFormatter.GetAssemblyQualifiedName));

            throw new InvalidOperationException(
                $"Node '{nodeDef.Id}' received multiple runtime input stream types for merge: {formattedTypes}. " +
                "Non-join nodes require a single runtime stream type.");
        }

        return distinctRuntimeTypes[0];
    }

    private static IDataStream MergeTyped<T>(
        IMergeStrategySelector selector,
        IEnumerable<IDataStream> pipes,
        MergeType mergeType,
        int? capacity,
        CancellationToken cancellationToken)
    {
        var strategy = (IMergeStrategy<T>)selector.GetStrategy(typeof(T), mergeType);
        return strategy.Merge(pipes.Cast<IDataStream<T>>(), capacity, cancellationToken);
    }
}
