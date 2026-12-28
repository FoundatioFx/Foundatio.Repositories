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
}
