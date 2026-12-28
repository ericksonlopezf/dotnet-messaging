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
public class KafkaWatermarkAdversarialChallengeTests
{
    [Fact]
    public void MinimalBugReproducer_SlowOffsetArrivingAfterGapBridge_PermanentlyHaltsTrackerAndLeaksMemory()
    {
        // 1. Initialize tracker with maxPending = 5
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 5);

        // 2. Track offsets 0 through 6
        for (long i = 0; i <= 6; i++)
        {
            tracker.Track(i);
        }

        // 3. Offsets 1 through 5 complete first (offset 0 is still in-flight)
        for (long i = 1; i <= 5; i++)
        {
            tracker.MarkCompleted(i);
        }

        // Because offset 0 was missing and maxPending (5) was reached,
        // gap-force-bridging bridged offset 0, and drained 1..5.
        // Highest committed watermark is now 5.
        tracker.PendingCommitCount.Should().Be(0);

        // 4. Now, the slow offset 0 finally completes!
        tracker.MarkCompleted(0);

        // Offset 0 is now inserted into _completed, but 0 <= _highestCommittedOffset (5).
        // It can NEVER be drained because _highestCommittedOffset is already 5!
        // And _completed.Min will be 0 forever!

        // 5. Now process message 6 which is contiguous with highest committed (5)
        tracker.Track(6);
        var commit = tracker.MarkCompleted(6);

        // If bug exists, commit is NULL because _completed.Min is 0, halting watermark!
        commit.Should().Be(7, "Contiguous offset 6 should advance watermark to 7");
    }

    [Fact]
    public void AdversarialGaps_MultipleSimultaneousDropouts_BufferNeverExceedsBoundAndDrainsMonotonically()
    {
        // Challenge: Simulate multiple dropout gaps at various positions.
        // Buffer bound is 30. We track 500 messages where every 15th message fails.
        const int maxPending = 30;
        const int totalMessages = 500;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: maxPending);

        var failedOffsets = new HashSet<long>();
        for (long i = 0; i < totalMessages; i++)
        {
            if (i % 15 == 0)
            {
                failedOffsets.Add(i);
            }
        }

        var observedCommits = new List<long>();
        var maxObservedPending = 0;

        for (long i = 0; i < totalMessages; i++)
        {
            tracker.Track(i);

            if (failedOffsets.Contains(i))
            {
                tracker.MarkFailed(i);
            }
            else
            {
                var commit = tracker.MarkCompleted(i);
                if (commit.HasValue)
                {
                    observedCommits.Add(commit.Value);
                }
            }

            if (tracker.PendingCommitCount > maxObservedPending)
            {
                maxObservedPending = tracker.PendingCommitCount;
            }

            // Buffer must NEVER exceed maxPending
            tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(
                maxPending,
                $"PendingCommitCount must never exceed maxPendingOffsets ({maxPending}) at offset {i}");
        }

        // Verify that watermark advanced across the sequence
        observedCommits.Should().NotBeEmpty();

        // Monotonicity check
        for (int i = 1; i < observedCommits.Count; i++)
        {
            observedCommits[i].Should().BeGreaterThan(
                observedCommits[i - 1],
                "Watermark commits must be strictly monotonic");
        }

        // At end, in-flight must be 0
        tracker.InFlightCount.Should().Be(0);
        // Pending commit count must be bounded
        tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(maxPending);
    }

    [Fact]
    public async Task MassiveConcurrentCompletion_10000OffsetsWithRandomGaps_MonotonicAndBounded()
    {
        // Challenge: 10,000 offsets completed concurrently in random order across 16 worker tasks,
        // with 5% randomly failed offsets.
        const int totalOffsets = 10000;
        const int maxPending = 100;
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: maxPending);

        var rng = new Random(1337);
        var failedOffsets = new HashSet<long>();
        for (long i = 0; i < totalOffsets; i++)
        {
            tracker.Track(i);
            if (rng.Next(100) < 5) // 5% failure rate
            {
                failedOffsets.Add(i);
            }
        }

        var shuffledOffsets = Enumerable.Range(0, totalOffsets).Select(x => (long)x).OrderBy(_ => rng.Next()).ToList();
        var commits = new ConcurrentBag<long>();
        var maxPendingObserved = 0;

        await Parallel.ForEachAsync(shuffledOffsets, new ParallelOptions { MaxDegreeOfParallelism = 16 }, (offset, ct) =>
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

            var currentPending = tracker.PendingCommitCount;
            if (currentPending > maxPendingObserved)
            {
                Interlocked.Exchange(ref maxPendingObserved, Math.Max(maxPendingObserved, currentPending));
            }

            return ValueTask.CompletedTask;
        });

        tracker.InFlightCount.Should().Be(0);
        tracker.PendingCommitCount.Should().BeLessThanOrEqualTo(maxPending);

        // All commits must be unique
        var commitList = commits.ToList();
        commitList.Should().OnlyHaveUniqueItems();

        // Commits must be strictly monotonic when sorted
        var sortedCommits = commitList.OrderBy(x => x).ToList();
        for (int i = 1; i < sortedCommits.Count; i++)
        {
            sortedCommits[i].Should().BeGreaterThan(sortedCommits[i - 1]);
        }

        // Final watermark must be near totalOffsets
        sortedCommits.Last().Should().BeGreaterThanOrEqualTo(totalOffsets - maxPending);
    }

    [Fact]
    public void SingleMessageStream_OffsetNegativeOneToZero_AdvancesCorrectly()
    {
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 10);
        tracker.Track(-1);
        var res = tracker.MarkCompleted(-1);
        res.Should().Be(0);

        tracker.Track(0);
        res = tracker.MarkCompleted(0);
        res.Should().Be(1);

        tracker.Track(1);
        res = tracker.MarkCompleted(1);
        res.Should().Be(2);

        tracker.InFlightCount.Should().Be(0);
        tracker.PendingCommitCount.Should().Be(0);
    }
}
