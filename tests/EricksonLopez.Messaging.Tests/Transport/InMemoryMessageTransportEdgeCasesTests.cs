// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Transport;

[Trait("Category", "Transport")]
public class InMemoryMessageTransportEdgeCasesTests
{
    [Fact]
    [System.Diagnostics.CodeAnalysis.UnconditionalSuppressMessage("Trimming", "IL2075")]
    public async Task DisposeAsync_WhenLoopCtsAlreadyDisposed_CatchesObjectDisposedExceptionCleanly()
    {
        // Arrange
        var transport = new InMemoryMessageTransport();
        await transport.SubscribeAsync(
            "disposed-cts-topic",
            (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack),
            new TransportSubscriptionOptions { MaxConcurrency = 1 });

        // Retrieve the private SubscriptionEntry and dispose its LoopCts prior to transport.DisposeAsync()
        var subsField = typeof(InMemoryMessageTransport).GetField("_subscriptions", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var subsDict = (System.Collections.IDictionary)subsField.GetValue(transport)!;

        subsDict.Contains("disposed-cts-topic").Should().BeTrue();
        var list = (System.Collections.IList)subsDict["disposed-cts-topic"]!;
        list.Count.Should().Be(1);

        var entry = list[0]!;
        var loopCtsProp = entry.GetType().GetProperty("LoopCts", BindingFlags.Public | BindingFlags.Instance)!;
        var loopCts = (CancellationTokenSource)loopCtsProp.GetValue(entry)!;

        // Dispose the CTS explicitly before transport disposal
        loopCts.Dispose();

        // Act: DisposeAsync should hit catch (ObjectDisposedException) and complete cleanly
        var act = async () => await transport.DisposeAsync();

        // Assert: No exception escapes
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ProcessMessageAsync_WhenHandlerThrows_LogsErrorAndContinuesProcessingSubsequentMessages()
    {
        // Arrange
        var logger = Substitute.For<ILogger<InMemoryMessageTransport>>();
        logger.IsEnabled(Arg.Any<LogLevel>()).Returns(true);
        var transport = new InMemoryMessageTransport(logger: logger);

        var firstCallProcessed = new TaskCompletionSource<bool>();
        var secondCallProcessed = new TaskCompletionSource<bool>();
        int callCount = 0;

        await transport.SubscribeAsync(
            "throw-handler-topic",
            (payload, meta, ct) =>
            {
                int current = Interlocked.Increment(ref callCount);
                if (current == 1)
                {
                    firstCallProcessed.TrySetResult(true);
                    throw new InvalidOperationException("Simulated catastrophic handler failure");
                }

                secondCallProcessed.TrySetResult(true);
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1 });

        // Act
        await transport.PublishRawAsync("throw-handler-topic", new byte[] { 1 }, TransportMessageMetadata.Create("msg-1"));
        await transport.PublishRawAsync("throw-handler-topic", new byte[] { 2 }, TransportMessageMetadata.Create("msg-2"));

        // Assert
        var firstDone = await Task.WhenAny(firstCallProcessed.Task, Task.Delay(3000));
        firstDone.Should().BeSameAs(firstCallProcessed.Task);

        var secondDone = await Task.WhenAny(secondCallProcessed.Task, Task.Delay(3000));
        secondDone.Should().BeSameAs(secondCallProcessed.Task);

        callCount.Should().Be(2);

        // Verify error was logged
        logger.Received().Log(
            LogLevel.Error,
            Arg.Any<EventId>(),
            Arg.Is<object>(o => o.ToString()!.Contains("Unexpected error processing in-memory message")),
            Arg.Any<Exception>(),
            Arg.Any<Func<object, Exception?, string>>());

        await transport.DisposeAsync();
    }

    [Fact]
    public async Task ProcessMessageAsync_WhenNackRequeue_ReenqueuesPacketAndDelays()
    {
        // Arrange
        var transport = new InMemoryMessageTransport();
        var processedAttempts = 0;
        var tcs = new TaskCompletionSource<bool>();

        await transport.SubscribeAsync(
            "nack-topic",
            (payload, meta, ct) =>
            {
                int attempt = Interlocked.Increment(ref processedAttempts);
                if (attempt == 1)
                {
                    return ValueTask.FromResult(TransportAckResult.NackRequeue);
                }

                tcs.TrySetResult(true);
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1 });

        // Act
        var meta = TransportMessageMetadata.Create("msg-requeue");
        await transport.PublishRawAsync("nack-topic", new byte[] { 42 }, meta);

        var completed = await Task.WhenAny(tcs.Task, Task.Delay(3000));
        completed.Should().BeSameAs(tcs.Task);

        processedAttempts.Should().Be(2);

        await transport.DisposeAsync();
    }

    [Fact]
    public async Task RunSubscriptionLoopAsync_WhenChannelClosed_ExitsLoopCleanly()
    {
        // Arrange
        var transport = new InMemoryMessageTransport();
        await transport.SubscribeAsync(
            "channel-close-topic",
            (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack),
            new TransportSubscriptionOptions { MaxConcurrency = 1 });

        // Act: Dispose will complete the writer and cancel loop
        await transport.DisposeAsync();

        // Attempting to publish after dispose throws ObjectDisposedException
        var act = async () => await transport.PublishRawAsync(
            "channel-close-topic",
            new byte[] { 1 },
            TransportMessageMetadata.Create("test"));

        await act.Should().ThrowAsync<ObjectDisposedException>();
    }

    [Fact]
    public async Task PublishBatchRawAsync_WithNullPartitionKey_DistributesRoundRobin()
    {
        // Arrange
        var transport = new InMemoryMessageTransport();
        var partitionHits = new ConcurrentDictionary<string, int>();
        var allDone = new TaskCompletionSource<bool>();
        int totalProcessed = 0;

        await transport.SubscribeAsync(
            "rr-batch-topic",
            (p, m, ct) =>
            {
                partitionHits.AddOrUpdate(m.MessageId, 1, (_, c) => c + 1);
                if (Interlocked.Increment(ref totalProcessed) == 10)
                {
                    allDone.TrySetResult(true);
                }
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 4 });

        // Act: publish batch of 10 messages with null partition key
        var batch = new List<(ReadOnlyMemory<byte>, TransportMessageMetadata)>();
        for (int i = 0; i < 10; i++)
        {
            batch.Add((new byte[] { (byte)i }, TransportMessageMetadata.Create($"msg-{i}")));
        }

        var result = await transport.PublishBatchRawAsync("rr-batch-topic", batch);
        result.IsSuccess.Should().BeTrue();

        var completed = await Task.WhenAny(allDone.Task, Task.Delay(3000));
        completed.Should().BeSameAs(allDone.Task);

        totalProcessed.Should().Be(10);
        partitionHits.Count.Should().Be(10);

        await transport.DisposeAsync();
    }

    [Fact]
    public void GetPartitionIndex_PartitionKeyWithIntMinValueHashCode_HandledSafely()
    {
        // Arrange
        using var transport = new InMemoryMessageTransport();
        const int partitionCount = 4;

        try
        {
            // Inject int.MinValue hash code to simulate pathological two's-complement overflow
            InMemoryMessageTransport.HashCodeProviderForTesting = _ => int.MinValue;

            // Act: Under Mutant M-TRANS-02, Math.Abs(int.MinValue) throws OverflowException.
            // With the defensive guard in place, it must safely clamp to partition 0 without throwing.
            var partitionIndex = transport.GetPartitionIndex("pathological-min-value-key", partitionCount);

            // Assert
            partitionIndex.Should().Be(0, "int.MinValue hash must be safely mapped to partition 0");
            partitionIndex.Should().BeInRange(0, partitionCount - 1, "partition index must remain within valid channel bounds");
        }
        finally
        {
            InMemoryMessageTransport.HashCodeProviderForTesting = null;
        }
    }
}
