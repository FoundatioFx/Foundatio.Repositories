using System;
using System.Collections;
using System.Collections.Generic;
using System.Dynamic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Foundatio.Repositories.Serialization;
using Xunit;

namespace Foundatio.Repositories.Tests.Serialization;

public class EmptyCollectionModifierTests
{
    private static readonly JsonSerializerOptions _options = new()
    {
        TypeInfoResolver = new DefaultJsonTypeInfoResolver
        {
            Modifiers = { EmptyCollectionModifier.Modify }
        }
    };

    [Fact]
    public void Modify_EmptyArray_OmitsProperty()
    {
        // Arrange
        var obj = new ModelWithArray { Name = "test", Values = [] };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_EmptyDictionary_OmitsProperty()
    {
        // Arrange
        var obj = new ModelWithDictionary { Name = "test", Tags = new Dictionary<string, string>() };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_EmptyList_OmitsProperty()
    {
        // Arrange
        var obj = new ModelWithList { Name = "test", Items = [] };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_EmptyReadOnlyCollection_OmitsProperty()
    {
        // Arrange
        var obj = new ModelWithReadOnlyCollection { Name = "test", Items = new List<string>().AsReadOnly() };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_ScalarProperties_PreservesAll()
    {
        // Arrange
        var obj = new ModelWithScalars { Name = "test", Count = 0, Active = false };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Count\":0,\"Active\":false}", json);
    }

    [Fact]
    public void Modify_NullCollection_OmitsProperty()
    {
        // Arrange
        var obj = new ModelWithList { Name = "test", Items = null! };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_PopulatedArray_IncludesProperty()
    {
        // Arrange
        var obj = new ModelWithArray { Name = "test", Values = [1, 2, 3] };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Values\":[1,2,3]}", json);
    }

    [Fact]
    public void Modify_PopulatedDictionary_IncludesProperty()
    {
        // Arrange
        var obj = new ModelWithDictionary { Name = "test", Tags = new Dictionary<string, string> { ["key"] = "val" } };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Tags\":{\"key\":\"val\"}}", json);
    }

    [Fact]
    public void Modify_PopulatedList_IncludesProperty()
    {
        // Arrange
        var obj = new ModelWithList { Name = "test", Items = ["a", "b"] };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Items\":[\"a\",\"b\"]}", json);
    }

    [Fact]
    public void Modify_PopulatedReadOnlyCollection_IncludesProperty()
    {
        // Arrange
        var obj = new ModelWithReadOnlyCollection { Name = "test", Items = new List<string> { "x", "y" }.AsReadOnly() };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Items\":[\"x\",\"y\"]}", json);
    }

    [Fact]
    public void Modify_EmptyIEnumerableProperty_OmitsProperty()
    {
        // Arrange - Enumerable.Empty<T>() does not implement ICollection, exercises the GetEnumerator fallback
        var obj = new ModelWithEnumerable { Name = "test", Items = Enumerable.Empty<string>() };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\"}", json);
    }

    [Fact]
    public void Modify_PopulatedIEnumerableProperty_IncludesProperty()
    {
        // Arrange
        var obj = new ModelWithEnumerable { Name = "test", Items = ["a"] };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Items\":[\"a\"]}", json);
    }

    [Fact]
    public void Modify_PopulatedIteratorEnumerable_IncludesProperty()
    {
        // Arrange - iterator method returns IEnumerable<T> that does NOT implement ICollection
        var obj = new ModelWithEnumerable { Name = "test", Items = YieldItems("x", "y") };

        // Act
        string json = JsonSerializer.Serialize(obj, _options);

        // Assert
        Assert.Equal("{\"Name\":\"test\",\"Items\":[\"x\",\"y\"]}", json);
    }

    [Theory]
    [MemberData(nameof(CollectionsWithoutNonGenericCount))]
    public void Modify_CollectionWithoutNonGenericCount_OmitsPropertyOnlyWhenEmptyOrNull(object document, string expectedJson)
    {
        // Act
        string json = JsonSerializer.Serialize(document, document.GetType(), _options);

        // Assert
        Assert.Equal(expectedJson, json);
    }

    [Fact]
    public void Modify_DefaultArraySegment_ThrowsAsItDoesWithoutTheModifier()
    {
        // A default ArraySegment<T> has a count of 0 and throws when it is enumerated. Reading its count would hide that.
        Assert.Throws<InvalidOperationException>(() => JsonSerializer.Serialize(new Model<ArraySegment<int>>(), _options));
        Assert.Throws<InvalidOperationException>(() => JsonSerializer.Serialize(new Model<ArraySegment<string>>(), _options));
        Assert.Throws<InvalidOperationException>(() => JsonSerializer.Serialize(new Model<IReadOnlyList<int>> { Items = default(ArraySegment<int>) }, _options));
    }

    public static TheoryData<object, string> CollectionsWithoutNonGenericCount()
    {
        var expando = new ExpandoObject();
        ((IDictionary<string, object?>)expando)["a"] = 1;

        return new TheoryData<object, string>
        {
            // HashSet<T> has a Count, but not through the non-generic ICollection.
            { new Model<HashSet<string>> { Items = [] }, """{"Name":"test"}""" },
            { new Model<HashSet<string>> { Items = ["a", "b"] }, """{"Name":"test","Items":["a","b"]}""" },
            { new Model<HashSet<string>> { Items = null! }, """{"Name":"test"}""" },
            { new Model<HashSet<int>> { Items = [] }, """{"Name":"test"}""" },
            { new Model<HashSet<int>> { Items = [1, 2] }, """{"Name":"test","Items":[1,2]}""" },
            { new Model<HashSet<int>> { Items = null! }, """{"Name":"test"}""" },
            { new Model<HashSet<int?>> { Items = [] }, """{"Name":"test"}""" },
            { new Model<HashSet<int?>> { Items = [1] }, """{"Name":"test","Items":[1]}""" },

            // The property is declared as an interface and holds a set.
            { new Model<IEnumerable<int>> { Items = new HashSet<int>() }, """{"Name":"test"}""" },
            { new Model<IEnumerable<int>> { Items = new HashSet<int> { 1 } }, """{"Name":"test","Items":[1]}""" },
            { new Model<IEnumerable> { Items = new HashSet<int>() }, """{"Name":"test"}""" },
            { new Model<IEnumerable> { Items = new HashSet<int> { 1 } }, """{"Name":"test","Items":[1]}""" },

            // A struct that is a collection.
            { new Model<ArraySegment<int>> { Items = new ArraySegment<int>([]) }, """{"Name":"test"}""" },
            { new Model<ArraySegment<int>> { Items = new ArraySegment<int>([1]) }, """{"Name":"test","Items":[1]}""" },
            { new Model<ArraySegment<string>> { Items = new ArraySegment<string>([]) }, """{"Name":"test"}""" },
            { new Model<ArraySegment<string>> { Items = new ArraySegment<string>(["a"]) }, """{"Name":"test","Items":["a"]}""" },

            // Only ICollection<T>: an ExpandoObject is a collection of key-value pairs.
            { new Model<ExpandoObject> { Items = new ExpandoObject() }, """{"Name":"test"}""" },
            { new Model<ExpandoObject> { Items = expando }, """{"Name":"test","Items":{"a":1}}""" },

            // Only IReadOnlyCollection<T>.
            { new Model<CountedSequence<string>> { Items = new CountedSequence<string>() }, """{"Name":"test"}""" },
            { new Model<CountedSequence<string>> { Items = new CountedSequence<string>("a") }, """{"Name":"test","Items":["a"]}""" },
            { new Model<CountedSequence<int>> { Items = new CountedSequence<int>() }, """{"Name":"test"}""" },
            { new Model<CountedSequence<int>> { Items = new CountedSequence<int>(1) }, """{"Name":"test","Items":[1]}""" },

            // No Count at all: only the enumerator can tell.
            { new Model<Sequence<string>> { Items = new Sequence<string>() }, """{"Name":"test"}""" },
            { new Model<Sequence<string>> { Items = new Sequence<string>("a") }, """{"Name":"test","Items":["a"]}""" },
            { new Model<Sequence<int>> { Items = new Sequence<int>() }, """{"Name":"test"}""" },
            { new Model<Sequence<int>> { Items = new Sequence<int>(1) }, """{"Name":"test","Items":[1]}""" }
        };
    }

    private static IEnumerable<string> YieldItems(params string[] values)
    {
        foreach (var v in values)
            yield return v;
    }

    private class ModelWithArray
    {
        public string Name { get; set; } = null!;
        public int[] Values { get; set; } = null!;
    }

    private class ModelWithDictionary
    {
        public string Name { get; set; } = null!;
        public Dictionary<string, string> Tags { get; set; } = null!;
    }

    private class ModelWithList
    {
        public string Name { get; set; } = null!;
        public List<string> Items { get; set; } = null!;
    }

    private class ModelWithReadOnlyCollection
    {
        public string Name { get; set; } = null!;
        public IReadOnlyCollection<string> Items { get; set; } = null!;
    }

    private class ModelWithScalars
    {
        public string Name { get; set; } = null!;
        public int Count { get; set; }
        public bool Active { get; set; }
    }

    private class ModelWithEnumerable
    {
        public string Name { get; set; } = null!;
        public IEnumerable<string> Items { get; set; } = null!;
    }

    private class Model<TCollection>
    {
        public string Name { get; set; } = "test";
        public TCollection Items { get; set; } = default!;
    }

    private sealed class CountedSequence<T>(params T[] items) : IReadOnlyCollection<T>
    {
        public int Count => items.Length;

        public IEnumerator<T> GetEnumerator()
        {
            return ((IEnumerable<T>)items).GetEnumerator();
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }
    }

    private sealed class Sequence<T>(params T[] items) : IEnumerable<T>
    {
        public IEnumerator<T> GetEnumerator()
        {
            return ((IEnumerable<T>)items).GetEnumerator();
        }

        IEnumerator IEnumerable.GetEnumerator()
        {
            return GetEnumerator();
        }
    }
}
