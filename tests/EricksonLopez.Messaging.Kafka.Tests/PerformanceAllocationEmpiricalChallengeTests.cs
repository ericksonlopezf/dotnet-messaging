// Copyright © Erickson Lopez. MIT License.
using System;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Threading;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EricksonLopez.Messaging.Kafka.Tests;

[Trait("Category", "Unit")]
public class PerformanceAllocationEmpiricalChallengeTests
{
    [Fact]
    public void PartitionOffsetTracker_MarkFailed_PermanentlyHaltsWatermark_AndLeaksUnboundedCompletedOffsets()
    {
        // Arrange
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 2000);
        const long initialOffset = 100;
        const int subsequentCount = 1000;

        // Initialize at offset 100
        tracker.Track(initialOffset);
        tracker.InFlightCount.Should().Be(1);

        // Act: Offset 100 fails
        tracker.MarkFailed(initialOffset);
        tracker.InFlightCount.Should().Be(0);
        tracker.PendingCommitCount.Should().Be(0);

        // Verify initial highest committed watermark is 99 (offset - 1)
        var field = typeof(PartitionOffsetTracker).GetField("_highestCommittedOffset",
            BindingFlags.NonPublic | BindingFlags.Instance);
        field.Should().NotBeNull();
        var highestCommitted = (long)field!.GetValue(tracker)!;
        highestCommitted.Should().Be(initialOffset - 1); // 99

        // Now process 1,000 subsequent offsets (101 to 1100), all succeeding
        for (long offset = initialOffset + 1; offset <= initialOffset + subsequentCount; offset++)
        {
            tracker.Track(offset);
            var commitResult = tracker.MarkCompleted(offset);

            // Watermark CANNOT advance because offset 100 was removed from _inFlight but never added to _completed
            commitResult.Should().BeNull(
                $"Watermark must stall when preceding offset {initialOffset} failed. Offset {offset} commit must be null.");
        }

        // Assert: Empirical Verification of MEM-01
        // 1. In-flight count is 0 (all tasks completed processing)
        tracker.InFlightCount.Should().Be(0);

        // 2. PendingCommitCount accumulated ALL 1,000 subsequent offsets indefinitely in _completed
        tracker.PendingCommitCount.Should().Be(subsequentCount,
            "Every completed offset after the failed offset is retained in _completed Red-Black tree indefinitely");

        // 3. Highest committed offset remains permanently frozen at 99
        highestCommitted = (long)field.GetValue(tracker)!;
        highestCommitted.Should().Be(initialOffset - 1);

        // Proof of gap-freeze: If offset 100 is now artificially marked completed (gap filled)
        tracker.Track(initialOffset);
        var unblockedCommit = tracker.MarkCompleted(initialOffset);

        // Watermark instantly drains all 1,000 items and advances to 1101!
        unblockedCommit.Should().Be(initialOffset + subsequentCount + 1);
        tracker.PendingCommitCount.Should().Be(0);
    }

    [Fact]
    public void PartitionOffsetTracker_WithBoundedPendingOffsets_PreventsUnboundedMemoryLeak()
    {
        // Arrange
        const int maxPending = 50;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: maxPending);
        const long initialOffset = 100;

        // Initialize at offset 100 and mark failed
        tracker.Track(initialOffset);
        tracker.MarkFailed(initialOffset);
        tracker.InFlightCount.Should().Be(0);
        tracker.PendingCommitCount.Should().Be(0);

        // Process offsets 101..150
        long? lastCommit = null;
        for (long offset = initialOffset + 1; offset <= initialOffset + maxPending; offset++)
        {
            tracker.Track(offset);
            lastCommit = tracker.MarkCompleted(offset);
        }

        // When maxPending reached, gaps are force-bridged and buffer is drained
        lastCommit.Should().Be(initialOffset + maxPending + 1);
        tracker.PendingCommitCount.Should().Be(0);
    }

    [Fact]
    public void MessageContext_IsReferenceType_AndAllocatesOnHeapPerDispatch()
    {
        // Assert type structure
        typeof(MessageContext).IsValueType.Should().BeFalse(
            "MessageContext is declared as 'public sealed class MessageContext', not a struct or ref struct");
        typeof(MessageContext).IsClass.Should().BeTrue();

        // Measure heap allocation per instance
        var metadata = TransportMessageMetadata.Create("benchmark.test.v1");
        var sp = new ServiceCollection().BuildServiceProvider();

        // Warm up JIT and ensure method tables are loaded
        WarmupAllocation(metadata, sp);

        // Measure allocations over 1000 iterations to get exact average per-instance allocation
        const int iterations = 1000;
        long before = GC.GetAllocatedBytesForCurrentThread();

        for (int i = 0; i < iterations; i++)
        {
            var ctx = CreateContextNoInlining(metadata, sp);
            // Prevent dead code elimination
            if (ctx.Metadata == null) throw new InvalidOperationException();
        }

        long after = GC.GetAllocatedBytesForCurrentThread();
        long totalAllocated = after - before;
        double bytesPerInstance = (double)totalAllocated / iterations;

        // MessageContext 64-bit layout:
        // Object Header (SyncBlock 8B + MethodTable 8B) = 16B
        // Fields: Metadata (8B) + ServiceProvider (8B) + CancellationToken (8B) + Message (8B) + _items (8B) = 40B
        // Total = 56 bytes
        bytesPerInstance.Should().Be(56.0,
            "MessageContext allocates exactly 56 bytes on 64-bit runtime heap per instance");
    }

    [Fact]
    public void MessageContext_ItemsAccess_AllocatesAdditionalDictionaryOnHeap()
    {
        var metadata = TransportMessageMetadata.Create("benchmark.test.v1");
        var sp = new ServiceCollection().BuildServiceProvider();
        var ctx = new MessageContext(metadata, sp);

        // Warmup Dictionary type and comparer
        _ = new System.Collections.Generic.Dictionary<string, object?>(StringComparer.Ordinal);

        long before = GC.GetAllocatedBytesForCurrentThread();
        var items = ctx.Items;
        long after = GC.GetAllocatedBytesForCurrentThread();

        items.Should().NotBeNull();
        long dictionaryAllocation = after - before;
        dictionaryAllocation.Should().BeGreaterThan(0,
            "Lazy Items dictionary initialization allocates additional heap memory when accessed");
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static MessageContext CreateContextNoInlining(TransportMessageMetadata metadata, IServiceProvider sp)
    {
        return new MessageContext(metadata, sp);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private static void WarmupAllocation(TransportMessageMetadata metadata, IServiceProvider sp)
    {
        for (int i = 0; i < 100; i++)
        {
            _ = CreateContextNoInlining(metadata, sp);
        }
    }
}
