using System.Collections.Generic;
using System.Linq;
using Foundatio.Repositories.Exceptions;
using Xunit;

namespace Foundatio.Repositories.Tests;

public class DocumentNotFoundExceptionTests
{
    [Fact]
    public void Constructor_WithOneId_SetsIdAndIds()
    {
        // Act
        var exception = new DocumentNotFoundException("1");

        // Assert
        Assert.Equal("1", exception.Id);
        Assert.Equal(["1"], exception.Ids);
    }

    [Fact]
    public void Constructor_WithSeveralIds_SetsOnlyIds()
    {
        // Act
        var exception = new DocumentNotFoundException(["1", "2"]);

        // Assert
        Assert.Null(exception.Id);
        Assert.Equal(["1", "2"], exception.Ids);
    }

    [Fact]
    public void Constructor_WhenListChangesLater_KeepsIds()
    {
        // Arrange
        var ids = new List<string> { "1", "2" };
        var exception = new DocumentNotFoundException(ids);

        // Act
        ids.Clear();

        // Assert
        Assert.Equal(["1", "2"], exception.Ids);
    }

    [Fact]
    public void Constructor_WithMoreThanTenIds_LimitsOnlyTheMessage()
    {
        // Arrange
        string[] ids = Enumerable.Range(1, 11).Select(i => $"id{i}").ToArray();

        // Act
        var exception = new DocumentNotFoundException(ids);

        // Assert
        Assert.Equal("11 documents could not be found (ids: id1, id2, id3, id4, id5, id6, id7, id8, id9, id10, ...)", exception.Message);
        Assert.Equal(ids, exception.Ids);
    }
}
