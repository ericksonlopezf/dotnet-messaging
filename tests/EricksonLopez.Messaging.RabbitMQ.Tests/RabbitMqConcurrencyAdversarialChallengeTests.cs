// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.RabbitMQ;
using EricksonLopez.Result;
using global::RabbitMQ.Client;
using global::RabbitMQ.Client.Events;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.RabbitMQ.Tests;

[Trait("Category", "Concurrency")]
public class RabbitMqConcurrencyAdversarialChallengeTests
{
    [Fact]
    public async Task ConcurrentPublish_100Operations_ReusesPooledChannelsAndRespectsPoolBound()
    {
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        var createdChannels = new ConcurrentBag<IChannel>();

        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var ch = Substitute.For<IChannel>();
                ch.IsOpen.Returns(true);
                ch.BasicPublishAsync(
                    Arg.Any<string>(),
                    Arg.Any<string>(),
                    Arg.Any<bool>(),
                    Arg.Any<BasicProperties>(),
                    Arg.Any<ReadOnlyMemory<byte>>(),
                    Arg.Any<CancellationToken>())
                    .Returns(new ValueTask(Task.Delay(5)));
                createdChannels.Add(ch);
                return Task.FromResult(ch);
            });

        factory.CreateConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(connection));

        using var transport = new RabbitMqMessageTransport(connectionFactory: factory);
        var metadata = TransportMessageMetadata.Create("stress.type");
        var payload = new byte[] { 1, 2, 3 };

        const int ops = 100;
        var tasks = new Task<EricksonLopez.Result.Result>[ops];
        for (int i = 0; i < ops; i++)
        {
            tasks[i] = transport.PublishRawAsync("dest.queue", payload, metadata, CancellationToken.None).AsTask();
        }

        var results = await Task.WhenAll(tasks);

        // All must succeed
        results.Should().AllSatisfy(r => r.IsSuccess.Should().BeTrue());

        // Max channels created must be bounded by Environment.ProcessorCount * 2
        var maxExpectedChannels = Math.Max(2, Environment.ProcessorCount * 2);
        createdChannels.Count.Should().BeLessThanOrEqualTo(
            maxExpectedChannels,
            $"Number of created channels ({createdChannels.Count}) should not exceed pool bound ({maxExpectedChannels})");

        // The pool should contain all created channels after completions
        var poolField = typeof(RabbitMqMessageTransport).GetField("_publishChannelPool", BindingFlags.NonPublic | BindingFlags.Instance);
        var pool = (ConcurrentQueue<IChannel>)poolField!.GetValue(transport)!;
        pool.Count.Should().Be(createdChannels.Count);
    }

    [Fact]
    public async Task SubscribeAsync_CanceledSetupToken_DoesNotAbortSubsequentConsumerDeliveries()
    {
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        var consumerChannel = Substitute.For<IChannel>();
        consumerChannel.IsOpen.Returns(true);

        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(consumerChannel));
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(connection));

        AsyncEventingBasicConsumer? consumer = null;
        await consumerChannel.BasicConsumeAsync(
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<IDictionary<string, object?>?>(),
            Arg.Do<IAsyncBasicConsumer>(c => consumer = c as AsyncEventingBasicConsumer),
            Arg.Any<CancellationToken>());

        using var transport = new RabbitMqMessageTransport(connectionFactory: factory);

        // Subscribe with a setup token that gets cancelled AFTER subscribe completes
        using var setupCts = new CancellationTokenSource();
        var handlerExecuted = false;
        var receivedTokenWasCancelled = true;

        var subResult = await transport.SubscribeAsync(
            "test.queue",
            (body, meta, ct) =>
            {
                handlerExecuted = true;
                receivedTokenWasCancelled = ct.IsCancellationRequested;
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions(),
            setupCts.Token);

        subResult.IsSuccess.Should().BeTrue();
        consumer.Should().NotBeNull();

        // CANCEL THE SETUP TOKEN
        setupCts.Cancel();

        // Deliver message with an uncancelled per-message token
        var deliverCts = new CancellationTokenSource();
        var ea = new BasicDeliverEventArgs(
            consumerTag: "tag",
            deliveryTag: 42UL,
            redelivered: false,
            exchange: "ex",
            routingKey: "rk",
            properties: new BasicProperties(),
            body: new ReadOnlyMemory<byte>(new byte[] { 1 }),
            cancellationToken: deliverCts.Token);

        await consumer!.HandleBasicDeliverAsync(
            ea.ConsumerTag, ea.DeliveryTag, ea.Redelivered, ea.Exchange, ea.RoutingKey, ea.BasicProperties, ea.Body, deliverCts.Token);

        handlerExecuted.Should().BeTrue("Handler should execute even though setup token was cancelled");
        receivedTokenWasCancelled.Should().BeFalse("Per-message token should NOT be cancelled by setup token cancellation");
        await consumerChannel.Received(1).BasicAckAsync(42UL, false, Arg.Is<CancellationToken>(ct => !ct.IsCancellationRequested));
    }

    [Fact]
    public async Task SubscribeAsync_DeliveryCancellation_TriggersCanceledTokenInHandler()
    {
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        var consumerChannel = Substitute.For<IChannel>();
        consumerChannel.IsOpen.Returns(true);

        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions>(), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(consumerChannel));
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(connection));

        AsyncEventingBasicConsumer? consumer = null;
        await consumerChannel.BasicConsumeAsync(
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<IDictionary<string, object?>?>(),
            Arg.Do<IAsyncBasicConsumer>(c => consumer = c as AsyncEventingBasicConsumer),
            Arg.Any<CancellationToken>());

        using var transport = new RabbitMqMessageTransport(connectionFactory: factory);
        var handlerReceivedCancellation = false;

        var subResult = await transport.SubscribeAsync(
            "test.queue",
            (body, meta, ct) =>
            {
                handlerReceivedCancellation = ct.IsCancellationRequested;
                return ValueTask.FromResult(TransportAckResult.NackRequeue);
            },
            new TransportSubscriptionOptions(),
            CancellationToken.None);

        subResult.IsSuccess.Should().BeTrue();

        // Deliver message with an ALREADY CANCELLED per-delivery token
        using var deliverCts = new CancellationTokenSource();
        deliverCts.Cancel();

        var ea = new BasicDeliverEventArgs(
            consumerTag: "tag",
            deliveryTag: 99UL,
            redelivered: false,
            exchange: "ex",
            routingKey: "rk",
            properties: new BasicProperties(),
            body: new ReadOnlyMemory<byte>(new byte[] { 1 }),
            cancellationToken: deliverCts.Token);

        await consumer!.HandleBasicDeliverAsync(
            ea.ConsumerTag, ea.DeliveryTag, ea.Redelivered, ea.Exchange, ea.RoutingKey, ea.BasicProperties, ea.Body, deliverCts.Token);

        handlerReceivedCancellation.Should().BeTrue("Handler must receive the cancelled per-delivery token");
    }
}
