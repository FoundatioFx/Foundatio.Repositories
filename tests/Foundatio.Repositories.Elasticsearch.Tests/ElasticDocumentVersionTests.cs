using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticDocumentVersionTests
{
    [Theory]
    [InlineData("", "", true)]
    [InlineData("", "0:0", true)]
    [InlineData("", "0:-2", true)]
    [InlineData("", "1:0", false)]
    [InlineData("1:42", "1:42", true)]
    [InlineData("1:42", "1:43", false)]
    [InlineData("1:42", "2:42", false)]
    public void Equals_WithEmptyAndAssignedVersions_FollowsEqualityContract(string left, string right, bool expected)
    {
        var first = ElasticDocumentVersion.Parse(left);
        var second = ElasticDocumentVersion.Parse(right);

        Assert.Equal(expected, first.Equals(second));
        Assert.Equal(expected, second.Equals(first));
        Assert.Equal(expected, first == second);
        Assert.Equal(!expected, first != second);
        if (expected)
            Assert.Equal(first.GetHashCode(), second.GetHashCode());
    }
}
