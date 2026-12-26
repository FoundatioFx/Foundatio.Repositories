using System.Linq;
using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Xunit;

namespace Foundatio.Repositories.Tests.Options;

public sealed class OptionsExtensionsTests
{
    private const string ListName = "@List";

    [Fact]
    public void Clone_WhenValuesAreAddedLater_KeepsBothQueriesApart()
    {
        // Arrange
        var source = new RepositoryQuery().Id("1").AddCollectionOptionValue(ListName, 1);

        // Act
        var clone = source.Clone();
        clone.Id("2").Id("3").AddCollectionOptionValue(ListName, 2).AddCollectionOptionValue(ListName, [3]);
        source.Id("4").Id(["5"]).AddCollectionOptionValue(ListName, 4);

        // Assert
        Assert.Equal(["1", "4", "5"], source.GetIds().Order());
        Assert.Equal([1, 4], source.SafeGetCollection<int>(ListName));
        Assert.Equal(["1", "2", "3"], clone.GetIds().Order());
        Assert.Equal([1, 2, 3], clone.SafeGetCollection<int>(ListName));
    }

    [Fact]
    public void MergeFrom_WhenValuesAreAddedLater_KeepsBothQueriesApart()
    {
        // Arrange
        var source = new RepositoryQuery().Id("1").AddCollectionOptionValue(ListName, 1);

        // Act
        var target = new RepositoryQuery().Id("0").MergeFrom(source);
        target.Id("2").AddCollectionOptionValue(ListName, 2);
        source.Id("3").AddCollectionOptionValue(ListName, 3);

        // Assert
        Assert.Equal(["1", "3"], source.GetIds().Order());
        Assert.Equal([1, 3], source.SafeGetCollection<int>(ListName));
        Assert.Equal(["1", "2"], target.GetIds().Order());
        Assert.Equal([1, 2], target.SafeGetCollection<int>(ListName));
    }
}
