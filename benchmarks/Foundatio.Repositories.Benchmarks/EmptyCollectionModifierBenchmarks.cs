using System.Buffers;
using System.Collections;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using BenchmarkDotNet.Attributes;
using Foundatio.Repositories.Serialization;

namespace Foundatio.Repositories.Benchmarks;

/// <summary>
/// Serializes a document with one collection property, empty and with items, for each kind of collection.
/// The options are the repository defaults plus <see cref="EmptyCollectionModifier"/>, which a consumer registers to opt in.
/// </summary>
/// <remarks>
/// The JSON goes to a reused writer and buffer, so <c>Allocated</c> is what the serializer and the modifier allocate
/// per document and does not include the output.
/// </remarks>
[MemoryDiagnoser]
public class EmptyCollectionModifierBenchmarks
{
    private readonly JsonSerializerOptions _options = new JsonSerializerOptions
    {
        TypeInfoResolver = new DefaultJsonTypeInfoResolver { Modifiers = { EmptyCollectionModifier.Modify } }
    }.ConfigureFoundatioRepositoryDefaults();

    private readonly ArrayBufferWriter<byte> _buffer = new(256);
    private Utf8JsonWriter _writer = null!;
    private CollectionDocument<HashSet<string>> _hashSetOfString = null!;
    private CollectionDocument<HashSet<int>> _hashSetOfInt = null!;
    private CollectionDocument<List<string>> _listOfString = null!;
    private CollectionDocument<Sequence<string>> _sequenceOfString = null!;

    [Params(0, 3)]
    public int Items { get; set; }

    [GlobalSetup]
    public void Setup()
    {
        _writer = new Utf8JsonWriter(_buffer);
        var numbers = Enumerable.Range(1, Items).ToList();
        var names = numbers.Select(number => $"tag{number}").ToList();

        _hashSetOfString = new CollectionDocument<HashSet<string>> { Values = [.. names] };
        _hashSetOfInt = new CollectionDocument<HashSet<int>> { Values = [.. numbers] };
        _listOfString = new CollectionDocument<List<string>> { Values = names };
        _sequenceOfString = new CollectionDocument<Sequence<string>> { Values = new Sequence<string>([.. names]) };
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _writer.Dispose();
    }

    [Benchmark]
    public long HashSetOfString()
    {
        return Serialize(_hashSetOfString);
    }

    [Benchmark]
    public long HashSetOfInt()
    {
        return Serialize(_hashSetOfInt);
    }

    [Benchmark]
    public long ListOfString()
    {
        return Serialize(_listOfString);
    }

    [Benchmark]
    public long SequenceOfString()
    {
        return Serialize(_sequenceOfString);
    }

    private long Serialize<T>(T document)
    {
        _buffer.ResetWrittenCount();
        _writer.Reset(_buffer);
        JsonSerializer.Serialize(_writer, document, _options);

        return _writer.BytesCommitted;
    }
}

public sealed class CollectionDocument<TCollection>
{
    public string Id { get; set; } = "6584a1f2c3d4e5f6a7b8c9d0";
    public TCollection Values { get; set; } = default!;
}

/// <summary>A sequence without a count: only its enumerator can tell whether it has items.</summary>
public sealed class Sequence<T>(T[] items) : IEnumerable<T>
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
