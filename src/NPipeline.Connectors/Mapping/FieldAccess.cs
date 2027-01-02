using System.Linq.Expressions;
using System.Reflection;
using NPipeline.Execution.Caching;

namespace NPipeline.Connectors.Mapping;

/// <summary>
///     The expressions that read and write one field in a compiled mapper: a direct call, or for a plugin's type a call
///     through a delegate, because <see cref="Expression.Call(Expression, MethodInfo, Expression[])" /> can keep the
///     plugin loaded (see <see cref="CollectibleAwareCache" />).
/// </summary>
internal static class FieldAccess
{
    // By reference, so a struct's own state carries over from field to field, as it does in a direct call.
    private delegate TValue ReadField<TReader, out TValue>(ref TReader reader, int ordinal);

    private delegate void WriteField<TWriter, in TValue>(ref TWriter writer, int ordinal, TValue value);

    public static Expression Read(ParameterExpression reader, MethodInfo getValue, Type type, int ordinal) =>
        type.IsCollectible
            ? Expression.Invoke(Forward(nameof(ReadValue), typeof(ReadField<,>), reader.Type, type), reader, Expression.Constant(ordinal))
            : Expression.Call(reader, getValue.MakeGenericMethod(type), Expression.Constant(ordinal));

    public static Expression Write(ParameterExpression writer, MethodInfo writeValue, Type type, int ordinal, Expression value) =>
        type.IsCollectible
            ? Expression.Invoke(Forward(nameof(WriteValue), typeof(WriteField<,>), writer.Type, type), writer, Expression.Constant(ordinal), value)
            : Expression.Call(writer, writeValue.MakeGenericMethod(type), Expression.Constant(ordinal), value);

    private static ConstantExpression Forward(string method, Type delegateType, Type fields, Type value) =>
        Expression.Constant(typeof(FieldAccess)
            .GetMethod(method, BindingFlags.NonPublic | BindingFlags.Static)!
            .MakeGenericMethod(fields, value)
            .CreateDelegate(delegateType.MakeGenericType(fields, value)));

    private static TValue ReadValue<TReader, TValue>(ref TReader reader, int ordinal)
        where TReader : IFieldReader => reader.GetValue<TValue>(ordinal);

    private static void WriteValue<TWriter, TValue>(ref TWriter writer, int ordinal, TValue value)
        where TWriter : IFieldWriter => writer.WriteValue(ordinal, value);
}
