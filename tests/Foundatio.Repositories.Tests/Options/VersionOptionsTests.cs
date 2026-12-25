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
        Assert.False(new CommandOptions().VersionCheck(false).ShouldSkipVersionCheck());
        Assert.True(new CommandOptions().VersionCheck(true).ShouldSkipVersionCheck());
    }

    [Fact]
    public void ShouldSkipVersionCheck_ByDefault_ReturnsFalse()
    {
        Assert.False(new CommandOptions().ShouldSkipVersionCheck());
        Assert.True(new CommandOptions().SkipVersionCheck().ShouldSkipVersionCheck());
    }
}
