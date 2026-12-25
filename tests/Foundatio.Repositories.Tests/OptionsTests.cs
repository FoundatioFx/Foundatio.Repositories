using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Xunit;

namespace Foundatio.Repositories.Tests;

public class OptionsTests
{
    [Fact]
    public void Clone_WhenValuesAreAdded_DoesNotChangeOriginal()
    {
        // Arrange
        var original = new RepositoryQuery().Id("1").AddCollectionOptionValue("names", "one");

        // Act
        var clone = original.Clone().Id("2").Id(["3", "4"]).AddCollectionOptionValue("names", "two").AddCollectionOptionValue("names", ["three", "four"]);

        // Assert
        Assert.Equal(["1", "2", "3", "4"], clone.GetIds());
        Assert.Equal(["one", "two", "three", "four"], clone.SafeGetCollection<string>("names"));
        Assert.Equal(["1"], original.GetIds());
        Assert.Equal(["one"], original.SafeGetCollection<string>("names"));
    }
}
