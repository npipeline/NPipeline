namespace NPipeline.Execution;

/// <summary>
///     Marks an execution strategy that hands back its output stream without reading any input, or a join base class that
///     reads both of its inputs together.
/// </summary>
/// <remarks>
///     The contract of <see cref="IExecutionStrategy" /> also allows reading the whole input first, and that of
///     <see cref="Nodes.IJoinNode{TIn1, TIn2, TOut}" /> allows reading one input after the other. Nothing else tells these
///     apart before the node runs. See <see cref="Services.FanOutBuffering" />.
/// </remarks>
internal interface IReadsInputLazily;
