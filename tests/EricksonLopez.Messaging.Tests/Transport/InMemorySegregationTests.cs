// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
namespace EricksonLopez.Messaging.Tests.Transport;

using EricksonLopez.Messaging.Transport.InMemory;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using NSubstitute;
using Xunit;

[Trait("Category", "Unit")]
public class InMemorySegregationTests
{
    [Fact]
    public void PartitionRouter_PartitionCountOneOrLess_AlwaysReturnsZero()
    {
        long counter = 0;
        InMemoryPartitionRouter.GetPartitionIndex(ref counter, "key-1", 1).Should().Be(0);
        InMemoryPartitionRouter.GetPartitionIndex(ref counter, "key-1", 0).Should().Be(0);
        InMemoryPartitionRouter.GetPartitionIndex(ref counter, null, 1).Should().Be(0);
    }

    [Fact]
    public void PartitionRouter_NullOrEmptyPartitionKey_UsesRoundRobinAndWrapsCorrectly()
    {
        long counter = -1;
        const int partitions = 4;

        var idx0 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, null, partitions);
        var idx1 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, string.Empty, partitions);
        var idx2 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, null, partitions);
        var idx3 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, string.Empty, partitions);
        var idx4 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, null, partitions);

        idx0.Should().Be(0);
        idx1.Should().Be(1);
        idx2.Should().Be(2);
        idx3.Should().Be(3);
        idx4.Should().Be(0);
    }

    [Fact]
    public void PartitionRouter_PartitionKeySpecified_ReturnsDeterministicHashModulo()
    {
        long counter = 0;
        const int partitions = 8;
        const string key = "order-xyz-123";

        var idx1 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, key, partitions);
        var idx2 = InMemoryPartitionRouter.GetPartitionIndex(ref counter, key, partitions);

        idx1.Should().Be(idx2);
        idx1.Should().BeInRange(0, partitions - 1);
        counter.Should().Be(0, "round-robin counter must not increment when key is provided");
    }

    [Fact]
    public void PartitionRouter_PathologicalIntMinValueHashCode_SafelyClampsToZero()
    {
        long counter = 0;
        const int partitions = 4;

        try
        {
            InMemoryPartitionRouter.HashCodeProviderForTesting = _ => int.MinValue;
            var index = InMemoryPartitionRouter.GetPartitionIndex(ref counter, "pathological-key", partitions);
            index.Should().Be(0);
        }
        finally
        {
            InMemoryPartitionRouter.HashCodeProviderForTesting = null;
        }
    }

    [Fact]
    public async Task DeferredDeliveryCoordinator_ExecuteDeferredDeliveryAsync_DelaysAndInvokesPublish()
    {
        var timeProvider = TimeProvider.System;
        var logger = NullLogger.Instance;
        bool published = false;

        Func<string, ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<Result>> publishFunc =
            (dest, payload, meta, ct) =>
            {
                published = true;
                return ValueTask.FromResult(Result.Success());
            };

        var coordinator = new InMemoryDeferredDeliveryCoordinator(timeProvider, logger, publishFunc);
        var metadata = new TransportMessageMetadata("msg-1", "test.msg", DateTimeOffset.UtcNow, "corr-1");

        await coordinator.ExecuteDeferredDeliveryAsync("dest.queue", new byte[] { 1, 2, 3 }, metadata, TimeSpan.FromMilliseconds(5), CancellationToken.None);

        published.Should().BeTrue();
    }

    [Fact]
    public async Task DeferredDeliveryCoordinator_ExecuteDeferredDeliveryAsync_WhenPublishThrows_LogsAndSwallowsException()
    {
        var timeProvider = TimeProvider.System;
        var logger = Substitute.For<ILogger>();

        Func<string, ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<Result>> publishFunc =
            (_, _, _, _) => throw new InvalidOperationException("Broker failure simulation");

        var coordinator = new InMemoryDeferredDeliveryCoordinator(timeProvider, logger, publishFunc);
        var metadata = new TransportMessageMetadata("msg-fail", "test.msg", DateTimeOffset.UtcNow, "corr-1");

        var act = () => coordinator.ExecuteDeferredDeliveryAsync("dest.queue", new byte[] { 1 }, metadata, TimeSpan.Zero, CancellationToken.None);

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task MessageProcessor_ProcessMessageAsync_WhenAck_DoesNotRequeue()
    {
        var logger = NullLogger.Instance;
        var processor = new InMemoryMessageProcessor(logger);
        var channel = Channel.CreateUnbounded<InMemoryMessageTransport.InMemoryPacket>();
        var metadata = new TransportMessageMetadata("msg-ack", "test.msg", DateTimeOffset.UtcNow, "corr-1");
        var packet = new InMemoryMessageTransport.InMemoryPacket(new byte[] { 1 }, metadata);

        await processor.ProcessMessageAsync(
            channel,
            (p, m, ct) => ValueTask.FromResult(TransportAckResult.Ack),
            packet,
            CancellationToken.None);

        channel.Reader.TryRead(out _).Should().BeFalse();
    }

    [Fact]
    public async Task MessageProcessor_ProcessMessageAsync_WhenNackRequeue_IncrementsDeliveryCountAndRequeues()
    {
        var logger = NullLogger.Instance;
        var processor = new InMemoryMessageProcessor(logger);
        var channel = Channel.CreateUnbounded<InMemoryMessageTransport.InMemoryPacket>();
        var headers = new Dictionary<string, string> { { "delivery-count", "2" } };
        var metadata = new TransportMessageMetadata("msg-requeue", "test.msg", DateTimeOffset.UtcNow, "corr-1", Headers: headers);
        var packet = new InMemoryMessageTransport.InMemoryPacket(new byte[] { 42 }, metadata);

        await processor.ProcessMessageAsync(
            channel,
            (p, m, ct) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            packet,
            CancellationToken.None);

        channel.Reader.TryRead(out var requeuedPacket).Should().BeTrue();
        requeuedPacket.Metadata.Headers.Should().NotBeNull();
        requeuedPacket.Metadata.Headers!["delivery-count"].Should().Be("3");
        requeuedPacket.Metadata.Headers!["x-delivery-count"].Should().Be("3");
    }

    [Fact]
    public async Task MessageProcessor_ProcessMessageAsync_WhenHandlerThrows_LogsErrorSafely()
    {
        var logger = Substitute.For<ILogger>();
        var processor = new InMemoryMessageProcessor(logger);
        var channel = Channel.CreateUnbounded<InMemoryMessageTransport.InMemoryPacket>();
        var metadata = new TransportMessageMetadata("msg-ex", "test.msg", DateTimeOffset.UtcNow, "corr-1");
        var packet = new InMemoryMessageTransport.InMemoryPacket(new byte[] { 1 }, metadata);

        var act = () => processor.ProcessMessageAsync(
            channel,
            (_, _, _) => throw new InvalidOperationException("Fatal handler failure"),
            packet,
            CancellationToken.None);

        await act.Should().NotThrowAsync();
    }
}
