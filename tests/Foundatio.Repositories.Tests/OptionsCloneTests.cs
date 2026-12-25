using Foundatio.Repositories.Options;
using Foundatio.Repositories.Queries;
using Xunit;

namespace Foundatio.Repositories.Tests;

public class OptionsCloneTests
{
    [Fact]
    public void Clone_WithDerivedQuery_KeepsTypeAndState()
    {
        // Arrange
        IRepositoryQuery query = new TenantQuery { Tenant = "first" }.Id("1");

        // Act
        var clone = Assert.IsType<TenantQuery>(query.Clone());
        clone.Id("2");

        // Assert
        Assert.Equal("first", clone.Tenant);
        Assert.Equal(typeof(string), clone.GetDocumentType());
        Assert.Equal(["1", "2"], clone.GetIds());
        Assert.Equal(["1"], query.GetIds());
    }

    [Fact]
    public void Clone_WithWrappedQuery_KeepsTypeAndDocumentType()
    {
        // Arrange
        IRepositoryQuery query = new RepositoryQuery(typeof(int)).As<string>().Id("1");

        // Act
        var clone = Assert.IsAssignableFrom<IRepositoryQuery<string>>(query.Clone());
        clone.Id("2");

        // Assert
        Assert.Equal(typeof(int), clone.GetDocumentType());
        Assert.Equal(["1", "2"], clone.GetIds());
        Assert.Equal(["1"], query.GetIds());
    }

    [Fact]
    public void Clone_WithDerivedOptions_KeepsTypeAndState()
    {
        // Arrange
        ICommandOptions<string> options = new TenantOptions { Tenant = "first" };
        options.PageLimit(5);

        // Act
        var typed = Assert.IsType<TenantOptions>(options.Clone());
        var untyped = Assert.IsType<TenantOptions>(((ICommandOptions)options).Clone());
        typed.PageLimit(10);

        // Assert
        Assert.Equal("first", typed.Tenant);
        Assert.Equal("first", untyped.Tenant);
        Assert.Equal(10, typed.GetLimit());
        Assert.Equal(5, options.GetLimit());
    }

    private sealed class TenantQuery : RepositoryQuery<string>
    {
        public string? Tenant { get; init; }
    }

    private sealed class TenantOptions : CommandOptions<string>
    {
        public string? Tenant { get; init; }
    }
}
