using System;
using System.Threading.Tasks;
using Foundatio.Caching;
using Foundatio.Jobs;
using Foundatio.Messaging;
using Foundatio.Queues;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Models;
using Foundatio.Xunit;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

/// <summary>Arguments that are refused before anything is sent, so these tests don't need Elasticsearch.</summary>
public sealed class RepositoryArgumentTests : TestWithLoggingBase
{
    private readonly EmployeeRepository _repository;

    public RepositoryArgumentTests(ITestOutputHelper output) : base(output)
    {
        _repository = new EmployeeRepository(new MyAppElasticConfiguration(new InMemoryQueue<WorkItemData>(), new InMemoryCacheClient(), new InMemoryMessageBus(), Log));
    }

    [Fact]
    public async Task PatchAsync_WithEmptyId_ThrowsArgumentException()
    {
        // Arrange
        var patch = new ActionPatch<Employee>(e => e.Name = "patched");

        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() => _repository.PatchAsync("", patch));
        await Assert.ThrowsAsync<ArgumentNullException>(() => _repository.PatchAsync(Id.Null, patch));
    }

    [Fact]
    public async Task RemoveAsync_WithEmptyId_ThrowsArgumentException()
    {
        // Act & Assert
        await Assert.ThrowsAsync<ArgumentException>(() => _repository.RemoveAsync(""));
        await Assert.ThrowsAsync<ArgumentException>(() => _repository.RemoveAsync(new Id("", "routing")));
        await Assert.ThrowsAsync<ArgumentNullException>(() => _repository.RemoveAsync(Id.Null));
    }
}
