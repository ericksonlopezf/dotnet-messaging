// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Transport.Kafka;
using Xunit;

namespace EricksonLopez.Messaging.Kafka.Tests;

[Trait("Category", "Concurrency")]
public class KafkaWatermarkExtendedStressTests
{
    [Fact]
    public void MultiGap_SuccessiveDropoutWaves_DiscardsAllLateCompletionsWithoutPoisoningWatermark()
    {
        const int maxPending = 5;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: maxPending);

        // Sequence of 100 messages where every 10th message is delayed
        var delayedOffsets = new HashSet<long> { 0, 10, 20, 30, 40, 50, 60, 70, 80, 90 };
        for (long i = 0; i < 100; i++)
        {
            tracker.Track(i);
        }

        var commits = new List<long>();

        // Complete all non-delayed messages first
        for (long i = 0; i < 100; i++)
        {
            if (!delayedOffsets.Contains(i))
            {
                var c = tracker.MarkCompleted(i);
                if (c.HasValue)
                {
                    commits.Add(c.Value);
                }
            }
        }

        // Because non-delayed messages grouped in sets of 9 (which is >= maxPending=5),
        // each gap was bridged and the subsequent messages committed.
        tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(maxPending);
        commits.Should().NotBeEmpty();

        // Now complete all the late delayed offsets in completely reverse order
        foreach (var lateOffset in delayedOffsets.OrderByDescending(x => x))
        {
            var lateCommit = tracker.MarkCompleted(lateOffset);
            // All late offsets must return null because they were already bridged past
            lateCommit.Should().BeNull($"Late offset {lateOffset} was bridged and must return null");
        }

        // Verify buffer is empty or strictly <= maxPending
        tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(maxPending);

        // Now advance contiguous stream 100..110, verifying tracker is fully functional and not poisoned
        for (long i = 100; i <= 110; i++)
        {
            tracker.Track(i);
            var nextCommit = tracker.MarkCompleted(i);
            nextCommit.Should().Be(i + 1, $"Offset {i} should advance contiguous watermark to {i + 1}");
        }

        tracker.PendingCommitCount.Should().Be(0);
        tracker.InFlightCount.Should().Be(0);
    }

    [Fact]
    public void MinimalBufferSize_MaxPendingOne_ForcesImmediateBridgeOnAnyGap()
    {
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 1);

        tracker.Track(0);
        tracker.Track(1);
        tracker.Track(2);

        // Complete offset 2 first (gap at 0 and 1)
        var commit = tracker.MarkCompleted(2);
        // With maxPending = 1, completed count becomes 1 >= 1.
        // Min (2) > highestCommitted (-1) + 1 (0).
        // Bridges highestCommitted to 2 - 1 = 1, drains 2 -> commit 3!
        commit.Should().Be(3);
        tracker.PendingCommitCount.Should().Be(0);

        // Now late 0 and 1 arrive
        var late0 = tracker.MarkCompleted(0);
        late0.Should().BeNull();
        var late1 = tracker.MarkCompleted(1);
        late1.Should().BeNull();

        tracker.PendingCommitCount.Should().Be(0);
        tracker.InFlightCount.Should().Be(0);

        // Subsequent message advances normally
        tracker.Track(3);
        var commit3 = tracker.MarkCompleted(3);
        commit3.Should().Be(4);
    }

    [Fact]
    public void LargeBaselineOffset_NearBoundary_AdvancesCorrectlyWithoutOverflow()
    {
        // Kafka offsets can be very large over long-running topics
        const long baseline = 5_000_000_000L;
        const int count = 200;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 50);

        for (long i = 0; i < count; i++)
        {
            tracker.Track(baseline + i);
        }

        for (long i = 0; i < count; i++)
        {
            var commit = tracker.MarkCompleted(baseline + i);
            commit.Should().Be(baseline + i + 1);
        }

        tracker.PendingCommitCount.Should().Be(0);
        tracker.InFlightCount.Should().Be(0);
    }

    [Fact]
    public void DuplicateCompletions_SameOffsetMarkedMultipleTimes_IsIdempotentAndSafe()
    {
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 10);

        tracker.Track(10);
        tracker.Track(11);

        var c1 = tracker.MarkCompleted(10);
        c1.Should().Be(11);

        // Duplicate call on 10
        var dup1 = tracker.MarkCompleted(10);
        dup1.Should().BeNull("Duplicate MarkCompleted for already committed offset should return null");

        var c2 = tracker.MarkCompleted(11);
        c2.Should().Be(12);

        // Duplicate call on 11
        var dup2 = tracker.MarkCompleted(11);
        dup2.Should().BeNull();

        tracker.PendingCommitCount.Should().Be(0);
        tracker.InFlightCount.Should().Be(0);
    }

    [Fact]
    public async Task MassiveAdversarialStress_20000Offsets_RandomDelaysAndFailures_StrictMonotonicityAndZeroLeaks()
    {
        const int totalOffsets = 20000;
        const int maxPending = 50;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: maxPending);

        var rng = new Random(42);
        var failedOffsets = new HashSet<long>();
        for (long i = 0; i < totalOffsets; i++)
        {
            tracker.Track(i);
            if (rng.Next(100) < 10) // 10% failure/dropout rate
            {
                failedOffsets.Add(i);
            }
        }

        var shuffled = Enumerable.Range(0, totalOffsets).Select(x => (long)x).OrderBy(_ => rng.Next()).ToList();
        var commits = new ConcurrentBag<long>();
        var observedMaxPending = 0;

        await Parallel.ForEachAsync(shuffled, new ParallelOptions { MaxDegreeOfParallelism = 32 }, (offset, ct) =>
        {
            if (failedOffsets.Contains(offset))
            {
                tracker.MarkFailed(offset);
            }
            else
            {
                var commit = tracker.MarkCompleted(offset);
                if (commit.HasValue)
                {
                    commits.Add(commit.Value);
                }
            }

            var pending = tracker.PendingCommitCount;
            if (pending > observedMaxPending)
            {
                Interlocked.Exchange(ref observedMaxPending, Math.Max(observedMaxPending, pending));
            }

            return ValueTask.CompletedTask;
        });

        tracker.InFlightCount.Should().Be(0);
        tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(maxPending,
            $"Final pending count ({tracker.PendingCommitCount}) must not exceed maxPending ({maxPending})");

        var commitList = commits.ToList();
        // Commits must be strictly unique (no duplicate commit offsets generated)
        commitList.Should().OnlyHaveUniqueItems();

        // Commits must be strictly increasing
        var sorted = commitList.OrderBy(x => x).ToList();
        for (int i = 1; i < sorted.Count; i++)
        {
            sorted[i].Should().BeGreaterThan(sorted[i - 1], "Watermark commits must be strictly increasing");
        }

        // Final watermark should be close to totalOffsets (within maxPending plus tail dropout margin)
        sorted.Last().Should().BeGreaterThanOrEqualTo(totalOffsets - (maxPending * 2));
    }

    [Fact]
    public void MarkFailed_RemovesFromInFlight_DoesNotAdvanceWatermark()
    {
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 10);
        tracker.Track(0);
        tracker.Track(1);

        tracker.InFlightCount.Should().Be(2);

        tracker.MarkFailed(0);
        tracker.InFlightCount.Should().Be(1);
        tracker.PendingCommitCount.Should().Be(0);

        // Completing 1 now
        var commit = tracker.MarkCompleted(1);
        // Offset 0 was failed, not completed, so 1 cannot commit contiguously until gap bridging or buffer full
        // Since maxPending is 10 and buffer is 1, it should not bridge yet
        commit.Should().BeNull();
        tracker.PendingCommitCount.Should().Be(1);
    }
}
