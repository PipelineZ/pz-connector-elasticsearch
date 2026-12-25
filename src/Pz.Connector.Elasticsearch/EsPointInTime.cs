using Elastic.Clients.Elasticsearch;
using Elastic.Transport;
using Microsoft.Extensions.Logging;

namespace Pz.Connector.Elasticsearch;

/// <summary>The one snapshot that every slice of a read pages through. Slices must share it: a slice is
/// cut from the snapshot's own document numbers, so slices of two snapshots can overlap or leave a
/// document out. The first slice to start opens it and the last to finish closes it; the source closes
/// what is left when a read ends early.</summary>
internal sealed class EsPointInTime(EsConnectionConfig connection, ElasticsearchClient client, EsDatasetConfig dataset, string name, ILogger logger)
{
    private static readonly TimeSpan CloseBudget = TimeSpan.FromSeconds(10);

    private readonly SemaphoreSlim _gate = new(1, 1);
    private string? _id;
    private int _finished;

    public async Task<string> AcquireAsync(CancellationToken ct)
    {
        await _gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            if (_id is { } open)
            {
                return open;
            }

            if (_finished > 0 && dataset.Partitions > 1)
            {
                // A new snapshot here would not line up with the slices already read. Planning the read
                // again gives all of them a new one, and that is what a retry does.
                throw new InvalidOperationException($"elasticsearch: dataset '{name}': a slice cannot be read again on its own");
            }

            var opened = await client.OpenPointInTimeAsync(
                new OpenPointInTimeRequest(Indices.Parse(dataset.Index)) { KeepAlive = new Duration(dataset.PitKeepAlive) }, ct).ConfigureAwait(false);
            ct.ThrowIfCancellationRequested();
            if (!opened.IsValidResponse || string.IsNullOrEmpty(opened.Id))
            {
                throw EsErrors.FromResponse(opened, connection.Redactor, $"dataset '{name}': opening a point in time on '{dataset.Index}'");
            }

            _finished = 0;
            return _id = opened.Id;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>A search may answer with a new id for the same snapshot; the newest one closes it.</summary>
    public void Renewed(string id) => Volatile.Write(ref _id, id);

    /// <summary>One slice is done, whether it read everything or not.</summary>
    public Task ReleaseAsync() => Interlocked.Increment(ref _finished) < dataset.Partitions ? Task.CompletedTask : CloseAsync();

    /// <summary>Best effort, on its own short budget rather than the read's token: a cancelled or
    /// failed read still frees its point in time, and one that cannot be freed expires by itself.</summary>
    public async Task CloseAsync()
    {
        if (Interlocked.Exchange(ref _id, null) is not { } id)
        {
            return;
        }

        using var cts = new CancellationTokenSource(CloseBudget);
        try
        {
            var closed = await client.ClosePointInTimeAsync(new ClosePointInTimeRequest { Id = id }, cts.Token).ConfigureAwait(false);
            if (!closed.IsValidResponse)
            {
                logger.LogDebug("elasticsearch: dataset {Dataset}: closing the point in time failed (HTTP {Status}); it expires on its own",
                    name, closed.ApiCallDetails.HttpStatusCode);
            }
        }
        catch (Exception ex) when (ex is OperationCanceledException or TransportException)
        {
            logger.LogDebug("elasticsearch: dataset {Dataset}: closing the point in time did not complete; it expires on its own", name);
        }
    }
}
