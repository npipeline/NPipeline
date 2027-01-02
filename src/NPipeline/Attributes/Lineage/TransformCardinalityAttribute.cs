namespace NPipeline.Attributes.Lineage;

/// <summary>
///     Describes how many outputs a transformation makes from how many inputs, for lineage purposes.
///     It decides how lineage matches outputs to inputs when the node does not report that itself. It never changes what
///     the node delivers.
/// </summary>
public enum TransformCardinality
{
    /// <summary>
    ///     One input item produces exactly one output item.
    /// </summary>
    OneToOne = 0,


    /// <summary>
    ///     One input item may produce zero or one output item.
    /// </summary>
    OneToZeroOrOne = 1,


    /// <summary>
    ///     One input item produces multiple output items.
    /// </summary>
    OneToMany = 2,


    /// <summary>
    ///     Multiple input items produce one output item.
    /// </summary>
    ManyToOne = 3,


    /// <summary>
    ///     Multiple input items produce multiple output items.
    /// </summary>
    ManyToMany = 4,
}

/// <summary>
///     Apply to transform nodes that do not make one output from each input, so lineage does not pair outputs with inputs
///     by position, or warn when their numbers differ. To say which inputs each output came from, use an
///     <see cref="NPipeline.Lineage.ILineageMapper" />.
/// </summary>
[AttributeUsage(AttributeTargets.Class, Inherited = false)]
public sealed class TransformCardinalityAttribute(TransformCardinality cardinality) : Attribute
{
    /// <summary>
    ///     Gets the declared cardinality of the transformation.
    /// </summary>
    public TransformCardinality Cardinality { get; } = cardinality;
}
