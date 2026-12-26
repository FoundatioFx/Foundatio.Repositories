using System;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Runtime.CompilerServices;
using System.Text.Json.Serialization.Metadata;

namespace Foundatio.Repositories.Serialization;

/// <summary>
/// A <see cref="JsonTypeInfo"/> modifier that suppresses serialization of empty or null collections.
/// When applied via <c>JsonSerializerOptions.TypeInfoResolver</c>, any property whose declared
/// type implements <see cref="IEnumerable"/> (excluding <see cref="string"/>) will be omitted
/// from the JSON output when the runtime value is <c>null</c> or contains zero elements.
/// </summary>
/// <remarks>
/// <para>
/// This replicates the Newtonsoft.Json behavior of <c>DefaultValueHandling.Ignore</c> for
/// collection-typed properties, reducing document noise in Elasticsearch and improving
/// round-trip fidelity during the STJ migration.
/// </para>
/// <para>
/// At registration time, any property whose type implements <see cref="IEnumerable"/>
/// (excluding <see cref="string"/>) is considered a collection. At serialization time:
/// </para>
/// <list type="number">
///   <item>If the value is <c>null</c>, the property is omitted.</item>
///   <item>If the value implements <see cref="ICollection"/>, the <c>Count</c> property is checked (O(1)).</item>
///   <item>If the value is a class that implements <see cref="IReadOnlyCollection{T}"/> of a reference type, such as a <c>HashSet&lt;string&gt;</c>, its <c>Count</c> is checked.</item>
///   <item>If the declared type is a sequence of a value type, such as a <c>HashSet&lt;int&gt;</c>, and the value is a class, the <c>Count</c> of <see cref="ICollection{T}"/> or <see cref="IReadOnlyCollection{T}"/> is checked. This needs dynamic code, so Native AOT skips it.</item>
///   <item>Otherwise, <c>GetEnumerator().MoveNext()</c> probes for emptiness (one element advance).</item>
/// </list>
/// </remarks>
public static class EmptyCollectionModifier
{
    /// <summary>
    /// Applies the empty-collection suppression modifier to the given <see cref="JsonTypeInfo"/>.
    /// Attach this to <see cref="DefaultJsonTypeInfoResolver.Modifiers"/> or use it with
    /// <c>JsonSerializerOptions.TypeInfoResolverChain</c>.
    /// </summary>
    public static void Modify(JsonTypeInfo typeInfo)
    {
        if (typeInfo.Kind != JsonTypeInfoKind.Object)
            return;

        var collectionProperties = typeInfo.Properties
            .Where(p => p.PropertyType != typeof(string))
            .Where(p => typeof(IEnumerable).IsAssignableFrom(p.PropertyType));

        foreach (var property in collectionProperties)
        {
            var existingPredicate = property.ShouldSerialize;
            var valueTypeCheck = CreateValueTypeCheck(property.PropertyType);
            property.ShouldSerialize = (obj, value) =>
            {
                if (existingPredicate is not null && !existingPredicate(obj, value))
                    return false;

                return valueTypeCheck is null ? IsNonEmptyCollection(value) : valueTypeCheck(value);
            };
        }
    }

    /// <summary>
    /// A collection of a value type, such as <c>HashSet&lt;int&gt;</c>, exposes its count only through interfaces that
    /// name the element type. The declared property type gives that type, so the check is created once per property.
    /// </summary>
    private static Func<object?, bool>? CreateValueTypeCheck(Type propertyType)
    {
        // A type with the non-generic ICollection already has its count read without a typed check.
        if (!RuntimeFeature.IsDynamicCodeSupported || typeof(ICollection).IsAssignableFrom(propertyType))
            return null;

        var elementType = propertyType.GetInterfaces().Prepend(propertyType)
            .Where(type => type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IEnumerable<>))
            .Select(type => type.GenericTypeArguments[0])
            .FirstOrDefault(type => type.IsValueType && !type.IsByRefLike);
        if (elementType is null)
            return null;

        var openMethod = new Func<object?, bool>(IsNonEmptyCollectionOf<int>).Method.GetGenericMethodDefinition();
        return openMethod.MakeGenericMethod(elementType).CreateDelegate<Func<object?, bool>>();
    }

    private static bool IsNonEmptyCollectionOf<T>(object? value)
    {
        return value switch
        {
            ICollection collection => collection.Count > 0,
            // A struct keeps the enumerator, as in IsNonEmptyCollection.
            ValueType => IsNonEmptyCollection(value),
            ICollection<T> collection => collection.Count > 0,
            IReadOnlyCollection<T> collection => collection.Count > 0,
            _ => IsNonEmptyCollection(value)
        };
    }

    private static bool IsNonEmptyCollection(object? value)
    {
        if (value is null)
            return false;

        if (value is ICollection collection)
            return collection.Count > 0;

        // IReadOnlyCollection<T> is covariant, so this matches a collection of any reference type, such as HashSet<string>.
        // A struct keeps the enumerator: a default ArraySegment<T> has a count of 0 and throws when it is enumerated.
        if (value is not ValueType && value is IReadOnlyCollection<object> references)
            return references.Count > 0;

        if (value is not IEnumerable enumerable)
            return true;

        var enumerator = enumerable.GetEnumerator();
        try
        {
            return enumerator.MoveNext();
        }
        finally
        {
            (enumerator as IDisposable)?.Dispose();
        }
    }
}
