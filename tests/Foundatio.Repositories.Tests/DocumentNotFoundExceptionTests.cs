using Foundatio.Repositories.Exceptions;
using Xunit;

namespace Foundatio.Repositories.Tests;

public class DocumentNotFoundExceptionTests
{
    [Fact]
    public void Constructor_WithOneId_SetsIdAndIds()
    {
        var exception = new DocumentNotFoundException("1");

        Assert.Equal("1", exception.Id);
        Assert.Equal(["1"], exception.Ids);
    }

    [Fact]
    public void Constructor_WithSeveralIds_SetsOnlyIds()
    {
        var exception = new DocumentNotFoundException(["1", "2"]);

        Assert.Null(exception.Id);
        Assert.Equal(["1", "2"], exception.Ids);
    }
}
