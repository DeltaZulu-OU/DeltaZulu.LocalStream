using System.Globalization;

namespace DeltaZulu.LocalStream.Storage;

/// <summary>A topic: a fixed set of partition logs plus partition routing.</summary>
internal sealed class TopicLog
{
    private readonly PartitionLog[] _partitions;
    private readonly object _writeGate = new();
    private bool _cappedWriteFailed;
    private int _roundRobin = -1;
    private long _cachedTotalSizeBytes;
    private bool _totalSizeBytesDirty = true;

    public TopicLog(string topicDirectory, TopicOptions options)
    {
        Options = options;
        _partitions = new PartitionLog[options.Partitions];
        for (var i = 0; i < options.Partitions; i++)
        {
            var partitionDirectory = Path.Combine(
                topicDirectory,
                "partitions",
                i.ToString("D6", CultureInfo.InvariantCulture));
            _partitions[i] = new PartitionLog(partitionDirectory, options.MaxSegmentBytes);
        }
    }

    public TopicOptions Options { get; }

    public int PartitionCount => _partitions.Length;

    /// <summary>
    /// Total on-disk bytes across all partitions. Cached until invalidated by
    /// retention. Avoids O(segments) summation on every append size check.
    /// </summary>
    public long TotalSizeBytes
    {
        get
        {
            lock (_writeGate)
            {
                if (_totalSizeBytesDirty)
                {
                    _cachedTotalSizeBytes = _partitions.Sum(p => p.SizeBytes);
                    _totalSizeBytesDirty = false;
                }

                return _cachedTotalSizeBytes;
            }
        }
    }

    public PartitionLog Partition(int index) => _partitions[index];

    public long? Append(
        string eventId,
        DateTimeOffset publishedUtc,
        AppendOptions? options,
        byte[] payloadJson,
        out int partition)
    {
        lock (_writeGate)
        {
            EnsureCappedWriteHealthy();
            partition = SelectPartition(options);
            var pending = new PartitionLog.PendingRecord(eventId, publishedUtc, options?.Key,
                options?.EventTimeUtc?.ToUniversalTime(), options?.Headers, payloadJson);
            return AppendOne(partition, pending);
        }
    }

    private long? AppendOne(int partition, PartitionLog.PendingRecord record)
    {
        try
        {
            return Options.MaxTotalBytes is { } cap
                ? _partitions[partition].AppendWithinBudget(record, cap - TotalSizeBytes)
                : _partitions[partition].AppendMany([record]);
        }
        catch
        {
            // A partial storage failure can leave physical bytes that the
            // in-memory accounting cannot establish. Do not admit more capped
            // writes until recovery rebuilds segment state.
            if (Options.MaxTotalBytes is not null)
            {
                _cappedWriteFailed = true;
            }
            throw;
        }
        finally
        {
            _totalSizeBytesDirty = true;
        }
    }

    private void EnsureCappedWriteHealthy()
    {
        if (_cappedWriteFailed)
        {
            throw new IOException("Capped topic requires storage recovery after an unsuccessful append.");
        }
    }

    /// <summary>
    /// Routes a batch. For capped topics, admission and exact framed writes
    /// are serialized under the topic gate. Uncapped topics retain grouped
    /// partition writes. A null offset means that record did not fit.
    /// </summary>
    public IReadOnlyList<(int Partition, long? Offset)> AppendBatch(
        IReadOnlyList<PartitionLog.PendingRecord> records,
        AppendOptions? options)
    {
        lock (_writeGate)
        {
            EnsureCappedWriteHealthy();
            var positions = new (int Partition, long? Offset)[records.Count];
            if (Options.MaxTotalBytes is not null)
            {
                for (var i = 0; i < records.Count; i++)
                {
                    var partition = SelectPartition(options);
                    positions[i] = (partition, AppendOne(partition, records[i]));
                }
                return positions;
            }

            var groups = new Dictionary<int, List<int>>();
            for (var i = 0; i < records.Count; i++)
            {
                var partition = SelectPartition(options);
                if (!groups.TryGetValue(partition, out var indexes))
                {
                    indexes = [];
                    groups[partition] = indexes;
                }
                indexes.Add(i);
            }

            try
            {
                foreach (var (partition, indexes) in groups)
                {
                    var group = indexes.Select(i => records[i]).ToList();
                    var firstOffset = _partitions[partition].AppendMany(group);
                    for (var i = 0; i < indexes.Count; i++)
                    {
                        positions[indexes[i]] = (partition, firstOffset + i);
                    }
                }
            }
            finally
            {
                _totalSizeBytesDirty = true;
            }

            return positions;
        }
    }

    public void ApplyRetention(DateTimeOffset nowUtc)
    {
        lock (_writeGate)
        {
            try
            {
                foreach (var partition in _partitions)
                {
                    partition.ApplyRetention(Options.Retention, nowUtc);
                }
            }
            finally
            {
                _totalSizeBytesDirty = true;
            }
        }
    }

    private int SelectPartition(AppendOptions? options)
    {
        if (options?.Partition is { } explicitPartition)
        {
            if (explicitPartition < 0 || explicitPartition >= _partitions.Length)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(options),
                    explicitPartition,
                    $"Topic '{Options.Name}' has {_partitions.Length} partitions.");
            }

            return explicitPartition;
        }

        if (options?.PartitionKey is { } key)
        {
            return StableHash(key) % _partitions.Length;
        }

        return (int)((uint)Interlocked.Increment(ref _roundRobin) % _partitions.Length);
    }

    /// <summary>FNV-1a; must stay stable across processes and runtime versions.</summary>
    private static int StableHash(string key)
    {
        var hash = 2166136261u;
        foreach (var c in key)
        {
            hash ^= c;
            hash *= 16777619u;
        }

        return (int)(hash & 0x7FFFFFFF);
    }
}
