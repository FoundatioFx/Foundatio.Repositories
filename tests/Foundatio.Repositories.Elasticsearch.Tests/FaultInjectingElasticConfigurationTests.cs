using System;
using System.Threading.Tasks;
using Elastic.Transport;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Configuration;
using Foundatio.Repositories.Elasticsearch.Tests.Repositories.Models;
using Foundatio.Repositories.Exceptions;
using Foundatio.Repositories.Utility;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class FaultInjectingElasticConfigurationTests : ElasticRepositoryTestBase
{
    private readonly FaultInjectingRequestInvoker _invoker;
    private readonly EmployeeRepository _repository;

    public FaultInjectingElasticConfigurationTests(ITestOutputHelper output) : base(output)
    {
        var configuration = new FaultInjectingElasticConfiguration(_workItemQueue, _cache, _messageBus, Log);
        _invoker = configuration.Invoker;
        _repository = new EmployeeRepository(configuration);
    }

    public override async ValueTask InitializeAsync()
    {
        await base.InitializeAsync();
        await RemoveDataAsync();
    }

    [Fact]
    public async Task Respond_WithQueuedResponse_AnswersOnlyTheNextMatchingRequest()
    {
        // Arrange
        var employee = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString());
        _invoker.Respond(HttpMethod.PUT, "/_doc/", 400, """{"error":{"type":"illegal_argument_exception","reason":"injected"},"status":400}""");

        // Act & Assert
        Assert.False(await _repository.ExistsAsync(employee.Id));
        await Assert.ThrowsAsync<DocumentException>(() => _repository.AddAsync(employee));
        Assert.False(await _repository.ExistsAsync(employee.Id));

        await _repository.AddAsync(employee);
        Assert.True(await _repository.ExistsAsync(employee.Id));
    }

    [Fact]
    public async Task DropResponse_WithMatchingRequest_FailsAfterElasticsearchAppliedIt()
    {
        // Arrange
        var employee = EmployeeGenerator.Generate(ObjectId.GenerateNewId().ToString());
        _invoker.DropResponse(HttpMethod.PUT, "/_doc/");

        // Act & Assert
        await Assert.ThrowsAnyAsync<Exception>(() => _repository.AddAsync(employee));
        Assert.True(await _repository.ExistsAsync(employee.Id));
    }
}
