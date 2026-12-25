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
        var ids = new Ids(new[] { new Id("first"), new Id("second", "parent"), new Id("third") }.Take(count));

        List<string> values = ids;

        Assert.Equal(new[] { "first", "parent-second", "third" }.Take(count), values);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(1)]
    [InlineData(3)]
    public void ImplicitConversion_ToCollection_PreservesOrderAndRouting(int count)
    {
        var ids = new Ids(new[] { new Id("first"), new Id("second", "parent"), new Id("third") }.Take(count));

        Collection<string> values = ids;

        Assert.Equal(new[] { "first", "parent-second", "third" }.Take(count), values);
    }
}
