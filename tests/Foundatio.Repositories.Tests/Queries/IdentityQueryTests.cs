using System;
using System.Collections.Generic;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Xunit;

namespace Foundatio.Repositories.Tests.Queries;

public sealed class IdentityQueryTests
{
    private static readonly string[] _idsDifferingOnlyByCase = ["Ab1", "aB1"];

    [Fact]
    public void Id_WithIdsDifferingOnlyByCase_KeepsBoth()
    {
        // Act
        var chained = new RepositoryQuery().Id("aB1").Id("Ab1");
        var array = new RepositoryQuery().Id("aB1", "Ab1");
        var enumerable = new RepositoryQuery().Id(new List<string> { "aB1", "Ab1" });

        // Assert
        AssertIds(chained.GetIds());
        AssertIds(array.GetIds());
        AssertIds(enumerable.GetIds());
    }

    [Fact]
    public void ExcludedId_WithIdsDifferingOnlyByCase_KeepsBoth()
    {
        // Act
        var chained = new RepositoryQuery().ExcludedId("aB1").ExcludedId("Ab1");
        var array = new RepositoryQuery().ExcludedId("aB1", "Ab1");
        var enumerable = new RepositoryQuery().ExcludedId(new List<string> { "aB1", "Ab1" });

        // Assert
        AssertIds(chained.GetExcludedIds());
        AssertIds(array.GetExcludedIds());
        AssertIds(enumerable.GetExcludedIds());
    }

    [Fact]
    public void Id_AfterCloneOrMerge_KeepsIdsDifferingOnlyByCase()
    {
        // Arrange
        var source = new RepositoryQuery().Id("aB1").ExcludedId("aB1");

        // Act
        var clone = source.Clone().Id("Ab1").ExcludedId("Ab1");
        var merged = new RepositoryQuery().MergeFrom(source).Id("Ab1").ExcludedId("Ab1");

        // Assert
        AssertIds(clone.GetIds());
        AssertIds(clone.GetExcludedIds());
        AssertIds(merged.GetIds());
        AssertIds(merged.GetExcludedIds());
    }

    [Fact]
    public void Id_WithRepeatedId_KeepsOne()
    {
        // Act
        var query = new RepositoryQuery().Id("aB1").Id("aB1", "aB1").ExcludedId("aB1").ExcludedId("aB1", "aB1");

        // Assert
        Assert.Equal("aB1", Assert.Single(query.GetIds()));
        Assert.Equal("aB1", Assert.Single(query.GetExcludedIds()));
    }

    [Fact]
    public void AddSetOptionValue_WithValuesDifferingOnlyByCase_KeepsFirst()
    {
        // Act
        var single = new RepositoryQuery().AddSetOptionValue("@Custom", "aB1").AddSetOptionValue("@Custom", "Ab1");
        var multiple = new RepositoryQuery().AddSetOptionValue("@Custom", _idsDifferingOnlyByCase);

        // Assert
        Assert.Equal("aB1", Assert.Single(single.SafeGetSet<string>("@Custom")));
        Assert.Equal("Ab1", Assert.Single(multiple.SafeGetSet<string>("@Custom")));
    }

    private static void AssertIds(ISet<string> actual)
    {
        string[] ids = [.. actual];
        Array.Sort(ids, StringComparer.Ordinal);
        Assert.Equal(_idsDifferingOnlyByCase, ids);
    }
}
