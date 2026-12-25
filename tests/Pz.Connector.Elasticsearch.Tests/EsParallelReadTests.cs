using System.Text;
using System.Text.Json;
using Apache.Arrow;
using Pz.Connectors.Abstractions;

namespace Pz.Connector.Elasticsearch.Tests;

[Collection("elasticsearch")]
[Trait("Category", "Docker")]
public sealed class EsParallelReadTests
{
    private const int Count = 2000;
    private readonly EsFixture _es;

    public EsParallelReadTests(EsFixture es)
    {
        _es = es;
        DockerFacts.SkipUnlessDocker();
    }

    private async Task<string> SeedAsync(int shards)
    {
        var index = EsFixture.NewName();
        await SendAsync(HttpMethod.Put, index,
            $"{{\"settings\":{{\"number_of_shards\":{shards},\"number_of_replicas\":0}},\"mappings\":{{\"properties\":{{\"n\":{{\"type\":\"long\"}}}}}}}}");
        await AddAsync(index, 0, Count);
        return index;
    }

    private Task AddAsync(string index, int from, int count) => SendAsync(HttpMethod.Post, $"{index}/_bulk?refresh=true",
        string.Concat(Enumerable.Range(from, count).Select(i => $"{{\"index\":{{}}}}\n{{\"n\":{i}}}\n")), "application/x-ndjson");

    private async Task<string> SendAsync(HttpMethod method, string path, string? body = null, string type = "application/json")
    {
        using var request = new HttpRequestMessage(method, "/" + path);
        if (body is not null)
        {
            request.Content = new StringContent(body, Encoding.UTF8, type);
        }

        using var response = await _es.Http.SendAsync(request);
        var text = await response.Content.ReadAsStringAsync();
        Assert.True(response.IsSuccessStatusCode, text);
        return text;
    }

    private async Task<int> OpenSnapshotsAsync()
    {
        using var stats = JsonDocument.Parse(await SendAsync(HttpMethod.Get, "_nodes/stats/indices/search"));
        return stats.RootElement.GetProperty("nodes").EnumerateObject()
            .Sum(n => n.Value.GetProperty("indices").GetProperty("search").GetProperty("open_contexts").GetInt32());
    }

    private Task<ISource> OpenAsync() =>
        ((ISourceConnector)new EsConnector()).OpenAsync(new ConnectorConfig(_es.ConnectionConfig()), CancellationToken.None).AsTask();

    private static DatasetSpec Spec(string index, int partitions) => new("elasticsearch", index,
        new Dictionary<string, object?> { ["index"] = index, ["partitions"] = partitions, ["page_size"] = 100 });

    private static async Task<List<long>> ReadAsync(IDatasetPartition partition)
    {
        var rows = new List<long>();
        await foreach (var batch in partition.ReadAsync(BatchOptions.Default, CancellationToken.None))
        {
            rows.AddRange(((Int64Array)batch.Column(0)).Select(v => v!.Value));
            batch.Dispose();
        }

        return rows;
    }

    [Theory]
    [InlineData(1)]
    [InlineData(3)]
    public async Task Slices_read_every_document_once_and_close_the_snapshot(int shards)
    {
        var index = await SeedAsync(shards);
        await using var source = await OpenAsync();
        var partitions = await source.PlanReadAsync(Spec(index, 4), ReadHints.None, CancellationToken.None);
        Assert.Equal(4, partitions.Count);

        var rows = await Task.WhenAll(partitions.Select(ReadAsync));

        Assert.True(rows.Count(r => r.Count > 0) > 1, "one slice read everything");
        Assert.Equal(Enumerable.Range(0, Count).Select(i => (long)i), rows.SelectMany(r => r).Order());
        Assert.Equal(0, await OpenSnapshotsAsync());
    }

    /// <summary>One snapshot for all slices: a slice that starts late must not see later documents.</summary>
    [Fact]
    public async Task A_slice_that_starts_late_reads_the_same_snapshot()
    {
        var index = await SeedAsync(1);
        await using var source = await OpenAsync();
        var partitions = await source.PlanReadAsync(Spec(index, 2), ReadHints.None, CancellationToken.None);

        var rows = await ReadAsync(partitions[0]);
        await AddAsync(index, Count, 500);
        rows.AddRange(await ReadAsync(partitions[1]));

        Assert.Equal(Enumerable.Range(0, Count).Select(i => (long)i), rows.Order());
        await Assert.ThrowsAsync<InvalidOperationException>(() => ReadAsync(partitions[0]));
    }

    [Fact]
    public async Task Disposing_the_source_closes_the_snapshot_of_a_read_that_stopped_early()
    {
        var index = await SeedAsync(1);
        await using (var source = await OpenAsync())
        {
            var partitions = await source.PlanReadAsync(Spec(index, 2), ReadHints.None, CancellationToken.None);
            await ReadAsync(partitions[0]);
            Assert.NotEqual(0, await OpenSnapshotsAsync());
        }

        Assert.Equal(0, await OpenSnapshotsAsync());
    }

    [Theory]
    [InlineData(0)]
    [InlineData(33)]
    public void Partitions_outside_the_range_is_refused(int partitions)
    {
        var errors = new List<string>();
        Assert.Null(EsDatasetConfig.Parse(Spec("i", partitions), errors));
        Assert.Contains("'partitions' must be an integer between 1 and 32", Assert.Single(errors));
    }
}
