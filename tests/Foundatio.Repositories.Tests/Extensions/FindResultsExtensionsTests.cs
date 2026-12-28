using System;
using Foundatio.Repositories.Extensions;
using Xunit;

namespace Foundatio.Repositories.Tests.Extensions;

public sealed class FindResultsExtensionsTests
{
    [Fact]
    public void ThrowIfAsyncQueryIsRunning_WithNullResults_ThrowsArgumentNullException()
    {
        // Act & Assert
        Assert.Throws<ArgumentNullException>(() => FindResultsExtensions.ThrowIfAsyncQueryIsRunning(null!));
    }
}
