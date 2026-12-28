// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Xunit;

namespace EricksonLopez.Messaging.Testing.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialTestingTests
{
    [Fact]
    public async Task InMemoryTestHarness_SubscribeFirstThenPublish_DeliversLiveMessagesInFifoOrderAndWakesAllConcurrentWaiters()
    {
        // Covers ELM-ADV-062
        await using var harness = new InMemoryTestHarness();

        var healthy = await harness.CheckReadinessAsync();
        healthy.Status.Should().Be(HealthStatus.Healthy);
        healthy.Description.Should().Be("InMemoryTestHarness is ready.");

        int liveWaitersCountDuringHandler = -1;
        var waitersField = typeof(InMemoryTestHarness).GetField("_waiters", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var waitersDict = (System.Collections.Concurrent.ConcurrentDictionary<string, List<TaskCompletionSource<bool>>>)waitersField.GetValue(harness)!;

        var subResult = await harness.SubscribeAsync(
            "orders.live",
            (_, _, _) =>
            {
                if (liveWaitersCountDuringHandler == -1 && waitersDict.TryGetValue("orders.live.v1", out var list))
                {
                    lock (list)
                    {
                        liveWaitersCountDuringHandler = list.Count;
                    }
                }
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions());
        subResult.IsSuccess.Should().BeTrue();

        var pubWaiters = Enumerable.Range(0, 10)
            .Select(_ => harness.WaitUntilPublishedAsync("orders.live.v1", TimeSpan.FromSeconds(3)).AsTask())
            .ToArray();
        var consumeWaiters = Enumerable.Range(0, 10)
            .Select(_ => harness.WaitUntilConsumedAsync("orders.live.v1", TimeSpan.FromSeconds(3)).AsTask())
            .ToArray();

        for (int i = 0; i < 5; i++)
        {
            var meta = TransportMessageMetadata.Create("orders.live.v1", null, null, null, null, null, 1, null, $"msg-{i}");
            var pub = await harness.PublishRawAsync("orders.live", Encoding.UTF8.GetBytes($"{{\"seq\":{i}}}"), meta);
            pub.IsSuccess.Should().BeTrue();
        }

        var pubOutcomes = await Task.WhenAll(pubWaiters);
        var consumeOutcomes = await Task.WhenAll(consumeWaiters);

        pubOutcomes.Should().AllBeEquivalentTo(true);
        consumeOutcomes.Should().AllBeEquivalentTo(true);
        liveWaitersCountDuringHandler.Should().Be(0, "SignalWaiters must clear the waiter list synchronously before invoking live subscribers");
        harness.PublishedMessages.Count.Should().Be(5);
        harness.ConsumedMessages.Count.Should().Be(5);
        harness.PublishedMessages.Select(m => m.Metadata.MessageId).Should().ContainInOrder("msg-0", "msg-1", "msg-2", "msg-3", "msg-4");
        harness.ConsumedMessages.Select(m => m.Metadata.MessageId).Should().ContainInOrder("msg-0", "msg-1", "msg-2", "msg-3", "msg-4");

        // Immediate fast-path return true when message type is already present
        (await harness.WaitUntilPublishedAsync("orders.live.v1", TimeSpan.FromMilliseconds(10))).Should().BeTrue();
        (await harness.WaitUntilConsumedAsync("orders.live.v1", TimeSpan.FromMilliseconds(10))).Should().BeTrue();

        // Second subscriber arriving after live delivery must NOT re-consume already-delivered IDs for that destination
        int secondSubDeliveries = 0;
        await harness.SubscribeAsync(
            "orders.live",
            (_, _, _) =>
            {
                Interlocked.Increment(ref secondSubDeliveries);
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions());
        secondSubDeliveries.Should().Be(0);
    }

    [Fact]
    public async Task InMemoryTestHarness_GuardsBatchPublishEmptyMessageIdsTimeoutCleanupAndDisposedReadiness_Enforced()
    {
        var harness = new InMemoryTestHarness();
        var validMeta = TransportMessageMetadata.Create("orders.batch.v1");

        // Guard clauses on PublishRawAsync, PublishBatchRawAsync, and SubscribeAsync
        await ((Func<Task>)(async () => await harness.PublishRawAsync(null!, ReadOnlyMemory<byte>.Empty, validMeta))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.PublishRawAsync("dest", ReadOnlyMemory<byte>.Empty, null!))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.PublishBatchRawAsync(null!, []))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.PublishBatchRawAsync("dest", null!))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.SubscribeAsync(null!, (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions()))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.SubscribeAsync("dest", null!, new TransportSubscriptionOptions()))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await harness.SubscribeAsync("dest", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), null!))).Should().ThrowAsync<ArgumentNullException>();

        // Timeout returns false and removes stale waiter cleanly so subsequent wait/signal works without leaking stale TCS
        (await harness.WaitUntilPublishedAsync("never.published", TimeSpan.FromMilliseconds(20))).Should().BeFalse();
        (await harness.WaitUntilConsumedAsync("never.consumed", TimeSpan.FromMilliseconds(20))).Should().BeFalse();

        var waitersField = typeof(InMemoryTestHarness).GetField("_waiters", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var waitersDict = (System.Collections.Concurrent.ConcurrentDictionary<string, List<TaskCompletionSource<bool>>>)waitersField.GetValue(harness)!;
        waitersDict["never.published"].Count.Should().Be(0, "timed-out waiter must be removed in finally block");

        // Direct TCS in _waiters without WaitForConditionAsync's finally block proves SignalWaiters executes list.Clear()
        var manualTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        waitersDict["orders.manual.clear.v1"] = [manualTcs];
        await harness.PublishRawAsync("orders.manual", new byte[] { 9 }, TransportMessageMetadata.Create("orders.manual.clear.v1"));
        (await manualTcs.Task).Should().BeTrue();
        waitersDict["orders.manual.clear.v1"].Count.Should().Be(0, "SignalWaiters must call list.Clear()");

        // Empty MessageId ("") messages published before SubscribeAsync must BOTH be delivered without deduplicating on empty string
        var emptyId1 = new TransportMessageMetadata(string.Empty, "orders.emptyid.v1", DateTimeOffset.UtcNow, "c1");
        var emptyId2 = new TransportMessageMetadata(string.Empty, "orders.emptyid.v1", DateTimeOffset.UtcNow, "c2");
        var batchRes = await harness.PublishBatchRawAsync("orders.empty", [(new byte[] { 1 }, emptyId1), (new byte[] { 2 }, emptyId2)]);
        batchRes.IsSuccess.Should().BeTrue();

        int emptyIdReceived = 0;
        await harness.SubscribeAsync(
            "orders.empty",
            (_, _, _) =>
            {
                Interlocked.Increment(ref emptyIdReceived);
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions());
        emptyIdReceived.Should().Be(2);

        // Live empty-MessageId publish after SubscribeAsync must also not pollute _deliveredPerDestination with ""
        await harness.PublishRawAsync("orders.empty", new byte[] { 3 }, new TransportMessageMetadata(string.Empty, "orders.emptyid.v1", DateTimeOffset.UtcNow, "c3"));
        emptyIdReceived.Should().Be(3);

        await harness.DisposeAsync();
        var disposed = await harness.CheckReadinessAsync();
        disposed.Status.Should().Be(HealthStatus.Unhealthy);
        disposed.Description.Should().Be("InMemoryTestHarness has been disposed.");
    }
}
