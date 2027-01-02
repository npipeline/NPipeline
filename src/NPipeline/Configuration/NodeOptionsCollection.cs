namespace NPipeline.Configuration;

/// <summary>
///     The options set for the nodes of a pipeline, looked up by node and by type. Immutable.
/// </summary>
/// <remarks>
///     A node has at most one set of options of each type: setting options of a type it already has replaces them.
/// </remarks>
public sealed class NodeOptionsCollection
{
    private readonly INodeOptions[] _defaults;
    private readonly Dictionary<string, INodeOptions[]> _nodes;

    private NodeOptionsCollection(Dictionary<string, INodeOptions[]> nodes, INodeOptions[] defaults)
    {
        _nodes = nodes;
        _defaults = defaults;
    }

    /// <summary>
    ///     A collection with no options.
    /// </summary>
    public static NodeOptionsCollection Empty { get; } = new([], []);

    /// <summary>
    ///     Gets the options of a type that apply to a node: the node's own, or else the pipeline's default.
    /// </summary>
    /// <typeparam name="TOptions">The type of the options, or an interface they implement.</typeparam>
    /// <param name="nodeId">The id of the node.</param>
    /// <returns>The options, or null if neither is set.</returns>
    public TOptions? Get<TOptions>(string nodeId) where TOptions : class, INodeOptions => GetOwn<TOptions>(nodeId) ?? GetDefault<TOptions>();

    /// <summary>
    ///     Gets the options of a type that were set for the node itself.
    /// </summary>
    /// <typeparam name="TOptions">The type of the options, or an interface they implement.</typeparam>
    /// <param name="nodeId">The id of the node.</param>
    /// <returns>The options, or null if the node has none of its own.</returns>
    public TOptions? GetOwn<TOptions>(string nodeId) where TOptions : class, INodeOptions
    {
        ArgumentNullException.ThrowIfNull(nodeId);

        return _nodes.TryGetValue(nodeId, out var options)
            ? Find<TOptions>(options)
            : null;
    }

    /// <summary>
    ///     Gets the pipeline's default options of a type.
    /// </summary>
    /// <typeparam name="TOptions">The type of the options, or an interface they implement.</typeparam>
    /// <returns>The options, or null if the pipeline has no default.</returns>
    public TOptions? GetDefault<TOptions>() where TOptions : class, INodeOptions => Find<TOptions>(_defaults);

    /// <summary>
    ///     Gets every set of options that was set for the node itself, for tools that show a pipeline's configuration.
    /// </summary>
    /// <param name="nodeId">The id of the node.</param>
    public IReadOnlyList<INodeOptions> GetAllOwn(string nodeId)
    {
        ArgumentNullException.ThrowIfNull(nodeId);
        return _nodes.GetValueOrDefault(nodeId, []);
    }

    /// <summary>
    ///     Returns a copy of the collection in which the node has these options.
    /// </summary>
    /// <param name="nodeId">The id of the node.</param>
    /// <param name="options">The options. They replace the node's options of the same type.</param>
    public NodeOptionsCollection With(string nodeId, INodeOptions options)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        ArgumentNullException.ThrowIfNull(options);

        return new NodeOptionsCollection(
            new Dictionary<string, INodeOptions[]>(_nodes) { [nodeId] = Replace(GetOwnArray(_nodes, nodeId), options) },
            _defaults);
    }

    /// <summary>
    ///     Returns a copy of the collection with these options as the default for every node without its own.
    /// </summary>
    /// <param name="options">The options. They replace the default of the same type.</param>
    public NodeOptionsCollection WithDefault(INodeOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new NodeOptionsCollection(_nodes, Replace(_defaults, options));
    }

    /// <summary>
    ///     Returns a copy of the collection in which one of the node's own options is swapped for another, which may be of a
    ///     different type.
    /// </summary>
    internal NodeOptionsCollection Replace(string nodeId, INodeOptions existing, INodeOptions replacement)
    {
        if (ReferenceEquals(existing, replacement))
            return this;

        INodeOptions[] options = [.. _nodes[nodeId].Select(own => ReferenceEquals(own, existing) ? replacement : own)];
        return new NodeOptionsCollection(new Dictionary<string, INodeOptions[]>(_nodes) { [nodeId] = options }, _defaults);
    }

    /// <summary>
    ///     Whether any node, or the pipeline's defaults, have options of a type.
    /// </summary>
    internal bool Any<TOptions>() where TOptions : class, INodeOptions
    {
        if (Find<TOptions>(_defaults) is not null)
            return true;

        foreach (var options in _nodes.Values)
        {
            if (Find<TOptions>(options) is not null)
                return true;
        }

        return false;
    }

    private static TOptions? Find<TOptions>(INodeOptions[] options) where TOptions : class, INodeOptions
    {
        foreach (var candidate in options)
        {
            if (candidate is TOptions match)
                return match;
        }

        return null;
    }

    private static INodeOptions[] GetOwnArray(Dictionary<string, INodeOptions[]> nodes, string nodeId) => nodes.GetValueOrDefault(nodeId, []);

    private static INodeOptions[] Replace(INodeOptions[] existing, INodeOptions options) =>
        [.. existing.Where(other => other.GetType() != options.GetType()), options];

    /// <summary>
    ///     Collects options one at a time without copying the collection for each.
    /// </summary>
    internal sealed class Builder
    {
        private readonly Dictionary<string, INodeOptions[]> _nodes = [];
        private INodeOptions[] _defaults = [];

        public void Set(string nodeId, INodeOptions options) => _nodes[nodeId] = Replace(GetOwnArray(_nodes, nodeId), options);

        public void SetDefault(INodeOptions options) => _defaults = Replace(_defaults, options);

        public TOptions? GetOwn<TOptions>(string nodeId) where TOptions : class, INodeOptions => Find<TOptions>(GetOwnArray(_nodes, nodeId));

        public void Clear()
        {
            _nodes.Clear();
            _defaults = [];
        }

        public NodeOptionsCollection Build() =>
            _nodes.Count == 0 && _defaults.Length == 0
                ? Empty
                : new NodeOptionsCollection(new Dictionary<string, INodeOptions[]>(_nodes), _defaults);
    }
}
