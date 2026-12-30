using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.Linq;
using Xunit;

namespace Foundatio.Repositories.Tests;

public class IdsTests
{
    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void ImplicitConversion_ToList_PreservesOrderAndRouting(int count)
    {
        // Arrange
        var ids = new Ids(new[] { new Id("first"), new Id("second", "parent"), new Id("third") }.Take(count));

        // Act
        List<string> values = ids;

        // Assert
        Assert.Equal(new[] { "first", "parent-second", "third" }.Take(count), values);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void ImplicitConversion_ToCollection_PreservesOrderAndRouting(int count)
    {
        // Arrange
        var ids = new Ids(new[] { new Id("first"), new Id("second", "parent"), new Id("third") }.Take(count));

        // Act
        Collection<string> values = ids;

        // Assert
        Assert.Equal(new[] { "first", "parent-second", "third" }.Take(count), values);
    }
}
