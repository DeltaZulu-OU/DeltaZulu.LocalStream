using System.Collections.Concurrent;
using System.Globalization;
using System.Text.Json;
using System.Text.Json.Serialization;
using DeltaZulu.LocalStream.Storage;

namespace DeltaZulu.LocalStream.Subscriptions;

/// <summary>
/// Durable per-subscription committed offsets. One checkpoint file per
/// subscription, topic, and partition; writes are atomic (temp + rename).
/// A committed offset of -1 means "no checkpoint".
/// </summary>
internal sealed class SubscriptionStore(string rootDirectory)
{
    public const long NoCheckpoint = -1;

    private sealed record CheckpointDocument(
        [property: JsonRequired] long CommittedOffset,
        [property: JsonRequired] DateTimeOffset UpdatedUtc);

    private readonly ConcurrentDictionary<(string Subscription, string Topic, int Partition), long> _cache = new();

    public long GetCommittedOffset(string subscriptionId, string topic, int partition)
    {
        return _cache.GetOrAdd((subscriptionId, topic, partition), key =>
        {
            var path = CheckpointPath(key.Subscription, key.Topic, key.Partition);
            if (!File.Exists(path))
            {
                return NoCheckpoint;
            }

            try
            {
                var document = JsonSerializer.Deserialize<CheckpointDocument>(File.ReadAllText(path));
                if (document is null || document.CommittedOffset < NoCheckpoint ||
                    document.CommittedOffset == long.MaxValue || document.UpdatedUtc == default)
                {
                    throw new JsonException("Invalid checkpoint document.");
                }

                return document.CommittedOffset;
            }
            catch (JsonException exception)
            {
                // A failed factory is not cached; an explicitly repaired checkpoint can be read again.
                throw new CorruptCheckpointException(key.Subscription, key.Topic, key.Partition, path, exception);
            }
        });
    }

    public void Commit(string subscriptionId, string topic, int partition, long offset)
    {
        var path = CheckpointPath(subscriptionId, topic, partition);
        Directory.CreateDirectory(Path.GetDirectoryName(path)!);

        var document = new CheckpointDocument(offset, DateTimeOffset.UtcNow);
        SafeFiles.WriteAllTextAtomic(path, JsonSerializer.Serialize(document));

        _cache[(subscriptionId, topic, partition)] = offset;
    }

    public void ClearCheckpoint(string subscriptionId, string topic, int partition)
    {
        var path = CheckpointPath(subscriptionId, topic, partition);
        File.Delete(path);
        _cache[(subscriptionId, topic, partition)] = NoCheckpoint;
    }

    private string CheckpointPath(string subscriptionId, string topic, int partition) =>
        Path.Combine(
            rootDirectory,
            "subscriptions",
            subscriptionId,
            topic,
            partition.ToString("D6", CultureInfo.InvariantCulture) + ".checkpoint");
}
