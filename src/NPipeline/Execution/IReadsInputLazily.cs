namespace NPipeline.Execution;

/// <summary>
///     Marks a node base class or an execution strategy that hands back its output stream without reading any input, and
///     then reads only as its output is read.
/// </summary>
/// <remarks>
///     The contracts of <see cref="IExecutionStrategy" />, <see cref="Nodes.IAggregateNode" /> and
///     <see cref="Nodes.IJoinNode" /> also allow reading the whole input first, and nothing else tells the two apart before
///     the node runs. See <see cref="Services.FanOutBuffering" />.
/// </remarks>
internal interface IReadsInputLazily;
