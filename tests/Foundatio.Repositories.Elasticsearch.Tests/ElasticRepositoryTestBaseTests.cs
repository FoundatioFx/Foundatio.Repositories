using System;
using System.Collections.Generic;
using System.Text;
using System.Threading.Tasks;
using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Xunit;

namespace Foundatio.Repositories.Elasticsearch.Tests;

public sealed class ElasticRepositoryTestBaseTests
{
    [Theory]
    [InlineData(200, "docker-cluster")] // The Elasticsearch image's default name, so it could be any local cluster.
    [InlineData(200, "FOUNDATIO-REPOSITORIES-TESTS")]
    [InlineData(403, ElasticRepositoryTestBase.TestClusterName)]
    public Task EnsureTestClusterAsync_WithUnverifiedCluster_Throws(int statusCode, string clusterName)
    {
        // Arrange
        var client = CreateClient(statusCode, clusterName);

        // Act & Assert
        return Assert.ThrowsAsync<InvalidOperationException>(() => ElasticRepositoryTestBase.EnsureTestClusterAsync(client));
    }

    [Fact]
    public async Task EnsureTestClusterAsync_WithSeveralUrls_Throws()
    {
        // Arrange - the second URL could be any cluster
        var nodes = new StaticNodePool([new Uri("http://localhost:9200"), new Uri("http://localhost:9201")]);
        var client = CreateClient(200, ElasticRepositoryTestBase.TestClusterName, nodes);

        // Act
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => ElasticRepositoryTestBase.EnsureTestClusterAsync(client));

        // Assert
        Assert.Contains("single URL", ex.Message);
    }

    [Fact]
    public Task EnsureTestClusterAsync_WithTestCluster_Succeeds()
    {
        // Arrange
        var client = CreateClient(200, ElasticRepositoryTestBase.TestClusterName);

        // Act & Assert
        return ElasticRepositoryTestBase.EnsureTestClusterAsync(client);
    }

    [Fact]
    public async Task EnsureReadyAsync_WithSecondClientOnOtherCluster_Throws()
    {
        // Arrange
        var client = CreateClient(200, ElasticRepositoryTestBase.TestClusterName);
        var otherClient = CreateClient(200, "docker-cluster", new SingleNodePool(new Uri("http://localhost:9201")));
        await ElasticRepositoryTestBase.EnsureReadyAsync(client);

        // Act & Assert
        await Assert.ThrowsAsync<InvalidOperationException>(() => ElasticRepositoryTestBase.EnsureReadyAsync(otherClient));
    }

    private static ElasticsearchClient CreateClient(int statusCode, string clusterName, NodePool? nodes = null)
    {
        var invoker = new InMemoryRequestInvoker(Encoding.UTF8.GetBytes($$"""{ "cluster_name": "{{clusterName}}" }"""), statusCode,
            exception: null, contentType: "application/json", headers: new Dictionary<string, IEnumerable<string>> { ["x-elastic-product"] = ["Elasticsearch"] });

        return new ElasticsearchClient(new ElasticsearchClientSettings(nodes ?? new SingleNodePool(new Uri("http://localhost:9200")), invoker));
    }
}
