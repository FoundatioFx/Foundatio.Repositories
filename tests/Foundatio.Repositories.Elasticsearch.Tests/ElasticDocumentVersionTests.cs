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
}
