// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Confluent.Kafka;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.Kafka;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Kafka.Tests;

[Trait("Category", "Unit")]
public class KafkaMessageTransportEdgeCasesTests
{
    [Fact]
    public async Task SubscribeAsync_ShutdownDrain_WhenInFlightTaskThrowsException_SuppressesExceptionAndClosesConsumerCleanly()
    {
        // Arrange: MaxConcurrency > 1 so that inFlightTasks is utilized
        var consumer = Substitute.For<IConsumer<string, byte[]>>();
        var logger = Substitute.For<ILogger<KafkaMessageTransport>>();
        using var cts = new CancellationTokenSource();

        var handlerStartedTcs = new TaskCompletionSource<bool>();
        var consumerClosedTcs = new TaskCompletionSource<bool>();

        consumer.When(c => c.Close())
            .Do(_ => consumerClosedTcs.TrySetResult(true));

        var testMessage = new Message<string, byte[]>
        {
            Key = "edge-key",
            Value = new byte[] { 1, 2, 3 },
            Headers = new Headers()
        };

        var consumeResult = new ConsumeResult<string, byte[]>
        {
            Topic = "fault-topic",
            Partition = new Partition(0),
            Offset = new Offset(100),
            Message = testMessage
        };

        int consumeCalls = 0;
        consumer.Consume(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            int c = Interlocked.Increment(ref consumeCalls);
            if (c == 1)
            {
                return consumeResult;
            }

            // For subsequent calls, block until cancellation
            Thread.Sleep(50);
            throw new OperationCanceledException();
        });

        using var transport = new KafkaMessageTransport(
            consumerFactory: _ => consumer,
            logger: logger);

        // Handler will wait until cancellation, then throw an exception
        await transport.SubscribeAsync(
            "fault-topic",
            async (p, m, ct) =>
            {
                handlerStartedTcs.TrySetResult(true);
                // Wait until cancellation occurs
                while (!ct.IsCancellationRequested)
                {
                    await Task.Delay(10, CancellationToken.None);
                }

                // Deliberately fault during shutdown drain
                throw new InvalidOperationException("Faulted background task during shutdown drain");
            },
            new TransportSubscriptionOptions { MaxConcurrency = 2 },
            cts.Token);

        // Wait until handler is actively in-flight
        var started = await Task.WhenAny(handlerStartedTcs.Task, Task.Delay(3000));
        started.Should().BeSameAs(handlerStartedTcs.Task);

        // Act: Trigger cancellation to initiate shutdown drain
        cts.Cancel();

        // Wait for consumer.Close() to be called in finally
        var closed = await Task.WhenAny(consumerClosedTcs.Task, Task.Delay(5000));
        closed.Should().BeSameAs(consumerClosedTcs.Task);

        // Assert: consumer was closed properly despite the in-flight task exception
        consumer.Received(1).Close();
    }
}
