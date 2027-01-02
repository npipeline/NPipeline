using NPipeline.Nodes;

namespace NPipeline.Graph;

/// <summary>
///     Represents a handle to a join node, which combines two inputs to produce a single output.
/// </summary>
/// <remarks>
///     Connect a source to <see cref="Left" /> or <see cref="Right" /> to say which input it feeds:
///     <code>
/// builder.Connect(orders, join.Left).Connect(payments, join.Right);
/// </code>
/// </remarks>
/// <typeparam name="TIn1">The type of the left input.</typeparam>
/// <typeparam name="TIn2">The type of the right input.</typeparam>
/// <typeparam name="TOut">The type of the output.</typeparam>
public sealed record JoinNodeHandle<TIn1, TIn2, TOut>(string Id) : NodeHandle(Id), IOutputNodeHandle<TOut>, INodeHandle
{
    /// <summary>
    ///     Gets a handle to the left input.
    /// </summary>
    public JoinInputHandle<TIn1> Left => new(Id, JoinInputSide.Left);

    /// <summary>
    ///     Gets a handle to the right input.
    /// </summary>
    public JoinInputHandle<TIn2> Right => new(Id, JoinInputSide.Right);
}

/// <summary>
///     Represents a handle to one input of a join. It can be used wherever a node that takes items of this type can.
/// </summary>
/// <typeparam name="TIn">The type of the input.</typeparam>
/// <param name="Id">The unique identifier of the join node.</param>
/// <param name="Side">The input of the join.</param>
public sealed record JoinInputHandle<TIn>(string Id, JoinInputSide Side) : NodeHandle(Id), IInputNodeHandle<TIn>, IJoinInputHandle;

/// <summary>
///     Lets the builder read the side of a <see cref="JoinInputHandle{TIn}" /> without knowing its item type.
/// </summary>
internal interface IJoinInputHandle
{
    JoinInputSide Side { get; }
}
