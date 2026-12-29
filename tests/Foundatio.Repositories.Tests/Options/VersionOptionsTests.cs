using System;
using Foundatio.Repositories.Options;
using Xunit;

namespace Foundatio.Repositories.Tests.Options;

public class VersionOptionsTests
{
    [Fact]
    [Obsolete("Calls the obsolete VersionCheck, like an application that was compiled against 8.0.1.")]
    public void VersionCheck_WhenCalledByAnOlderAssembly_KeepsItsMeaning()
    {
        // Act
        bool skipsWhenFalse = new CommandOptions().VersionCheck(false).ShouldSkipVersionCheck();
        bool skipsWhenTrue = new CommandOptions().VersionCheck(true).ShouldSkipVersionCheck();

        // Assert
        Assert.False(skipsWhenFalse);
        Assert.True(skipsWhenTrue);
    }

    [Fact]
    public void ShouldSkipVersionCheck_ByDefault_ReturnsFalse()
    {
        // Act
        bool skipsByDefault = new CommandOptions().ShouldSkipVersionCheck();
        bool skipsWhenAsked = new CommandOptions().SkipVersionCheck().ShouldSkipVersionCheck();

        // Assert
        Assert.False(skipsByDefault);
        Assert.True(skipsWhenAsked);
    }

    [Fact]
    public void RequireVersionCheck_AfterSkipVersionCheck_RestoresCheckOnSameOptions()
    {
        // Arrange
        var options = new CommandOptions().SkipVersionCheck();

        // Act
        options.RequireVersionCheck();

        // Assert
        Assert.False(options.ShouldSkipVersionCheck());
    }
}
