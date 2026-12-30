using System;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticDocumentVersionTests
{
    [Theory]
    [InlineData("", "", 0)]
    [InlineData("", "0:0", 0)]
    [InlineData("", "0:-2", 0)]
    [InlineData("", "1:0", -1)]
    [InlineData("-1:5", "", 1)]
    [InlineData("1:42", "1:42", 0)]
    [InlineData("1:42", "1:43", -1)]
    [InlineData("1:42", "2:41", -1)]
    public void Equals_WithEmptyAndAssignedVersions_AgreesWithHashCodeAndCompareTo(string left, string right, int expectedOrder)
    {
        // Arrange
        var first = ElasticDocumentVersion.Parse(left);
        var second = ElasticDocumentVersion.Parse(right);
        bool expectedEqual = expectedOrder is 0;

        // Act & Assert
        Assert.Equal(expectedEqual, first.Equals(second));
        Assert.Equal(expectedEqual, second.Equals(first));
        Assert.Equal(expectedEqual, first == second);
        Assert.Equal(!expectedEqual, first != second);
        Assert.Equal(expectedOrder, Math.Sign(first.CompareTo(second)));
        Assert.Equal(-expectedOrder, Math.Sign(second.CompareTo(first)));
        if (expectedEqual)
            Assert.Equal(first.GetHashCode(), second.GetHashCode());
    }

    [Theory]
    [InlineData("", "invalid", true)]
    [InlineData("", "", true)]
    [InlineData("", "1:42", false)]
    [InlineData("1:42", "invalid", false)]
    [InlineData("1:42", "1:42", true)]
    public void Equals_WithString_AgreesWithParsedVersion(string version, string text, bool expected)
    {
        // Arrange
        var parsed = ElasticDocumentVersion.Parse(version);

        // Act & Assert: a string that isn't a version is parsed as an empty one
        Assert.Equal(expected, parsed.Equals((object)text));
        Assert.Equal(expected, parsed == text);
        Assert.Equal(expected, parsed.CompareTo((object)text) is 0);
    }
}
