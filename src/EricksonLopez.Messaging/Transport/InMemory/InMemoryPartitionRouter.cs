// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;

namespace EricksonLopez.Messaging.Transport.InMemory;

/// <summary>
/// Computes destination partition indices using round-robin or hash partitioning.
/// </summary>
internal sealed class InMemoryPartitionRouter
{
    [ThreadStatic]
    private static Func<string, int>? CustomHashProvider;

    /// <summary>
    /// Internal test hook to inject deterministic hash codes for partition key edge case verification.
    /// Thread-static ensures zero cross-thread pollution during concurrent test execution.
    /// </summary>
    internal static Func<string, int>? HashCodeProviderForTesting
    {
        get => CustomHashProvider;
        set => CustomHashProvider = value;
    }

    /// <summary>
    /// Computes the partition index for the specified partition key and partition count.
    /// </summary>
    /// <param name="roundRobinCounter">Reference to the round-robin counter.</param>
    /// <param name="partitionKey">The optional partition key.</param>
    /// <param name="partitionCount">The total number of partitions.</param>
    /// <returns>The computed zero-based partition index.</returns>
    public static int GetPartitionIndex(ref long roundRobinCounter, string? partitionKey, int partitionCount)
    {
        if (partitionCount <= 1) return 0;

        if (string.IsNullOrEmpty(partitionKey))
        {
            var count = Interlocked.Increment(ref roundRobinCounter);
            return (int)((ulong)count % (ulong)partitionCount);
        }

        int hash = HashCodeProviderForTesting != null
            ? HashCodeProviderForTesting(partitionKey)
            : partitionKey.GetHashCode(StringComparison.Ordinal);

        if (hash == int.MinValue) hash = 0;
        return Math.Abs(hash) % partitionCount;
    }
}
