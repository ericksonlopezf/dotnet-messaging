// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Tests.EndToEnd;

using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

[Trait("Category", "EndToEnd")]
public class RealWorldMessagingWorkflowTests
{

    [MessageType("ecommerce.order.create.v1")]
    public sealed record CreateOrderCommand(Guid OrderId, string CustomerId, decimal Total) : IMessage;

    [MessageType("ecommerce.order.created.v1")]
    public sealed record OrderCreatedEvent(Guid OrderId, decimal Total) : IMessage;

    [MessageType("ecommerce.payment.processed.v1")]
    public sealed record PaymentProcessedEvent(Guid OrderId, string PaymentTransactionId) : IMessage;

    [MessageType("ecommerce.order.fulfilled.v1")]
    public sealed record OrderFulfilledEvent(Guid OrderId, string TrackingNumber) : IMessage;

    public sealed class SagaAuditLog
    {
        public ConcurrentBag<(string Step, string MessageId, string CorrelationId, string? CausationId)> Steps { get; } = new();
        public TaskCompletionSource<bool> SagaCompleted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class OrderCreationHandler : IMessageHandler<CreateOrderCommand>
    {
        private readonly IMessagePublisher _publisher;
        private readonly SagaAuditLog _audit;

        public OrderCreationHandler(IMessagePublisher publisher, SagaAuditLog audit)
        {
            _publisher = publisher;
            _audit = audit;
        }

        public async ValueTask<Result> HandleAsync(CreateOrderCommand message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _audit.Steps.Add(("CreateOrder", context.Metadata.MessageId, context.Metadata.CorrelationId, context.Metadata.CausationId));

            // Publish next step event preserving correlation and setting causation
            var next = new OrderCreatedEvent(message.OrderId, message.Total);
            return await _publisher.PublishAsync(next, new MessagePublishOptions
            {
                CorrelationId = context.Metadata.CorrelationId,
                CausationId = context.Metadata.MessageId
            }, cancellationToken);
        }
    }

    public sealed class PaymentProcessingHandler : IMessageHandler<OrderCreatedEvent>
    {
        private readonly IMessagePublisher _publisher;
        private readonly SagaAuditLog _audit;

        public PaymentProcessingHandler(IMessagePublisher publisher, SagaAuditLog audit)
        {
            _publisher = publisher;
            _audit = audit;
        }

        public async ValueTask<Result> HandleAsync(OrderCreatedEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _audit.Steps.Add(("ProcessPayment", context.Metadata.MessageId, context.Metadata.CorrelationId, context.Metadata.CausationId));

            var next = new PaymentProcessedEvent(message.OrderId, $"TX-{Guid.NewGuid():N}");
            return await _publisher.PublishAsync(next, new MessagePublishOptions
            {
                CorrelationId = context.Metadata.CorrelationId,
                CausationId = context.Metadata.MessageId
            }, cancellationToken);
        }
    }

    public sealed class FulfillmentHandler : IMessageHandler<PaymentProcessedEvent>
    {
        private readonly IMessagePublisher _publisher;
        private readonly SagaAuditLog _audit;

        public FulfillmentHandler(IMessagePublisher publisher, SagaAuditLog audit)
        {
            _publisher = publisher;
            _audit = audit;
        }

        public async ValueTask<Result> HandleAsync(PaymentProcessedEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _audit.Steps.Add(("FulfillOrder", context.Metadata.MessageId, context.Metadata.CorrelationId, context.Metadata.CausationId));

            var next = new OrderFulfilledEvent(message.OrderId, $"TRACK-FEDEX-{message.OrderId:N}");
            var pubResult = await _publisher.PublishAsync(next, new MessagePublishOptions
            {
                CorrelationId = context.Metadata.CorrelationId,
                CausationId = context.Metadata.MessageId
            }, cancellationToken);

            _audit.SagaCompleted.TrySetResult(true);
            return pubResult;
        }
    }

    [Fact]
    public async Task Scenario1_MultiStepDistributedSaga_ExecutesEndToEndWithStrictCausalityChain()
    {
        // Arrange
        var audit = new SagaAuditLog();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(audit);
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());
        services.AddMessaging();

        services.AddMessageHandler<CreateOrderCommand, OrderCreationHandler>();
        services.AddMessageHandler<OrderCreatedEvent, PaymentProcessingHandler>();
        services.AddMessageHandler<PaymentProcessedEvent, FulfillmentHandler>();

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("ecommerce.order.create.v1");
            concreteConsumer.AddDestination("ecommerce.order.created.v1");
            concreteConsumer.AddDestination("ecommerce.payment.processed.v1");
            concreteConsumer.AddDestination("ecommerce.order.fulfilled.v1");
        }

        await consumer.StartAsync(CancellationToken.None);

        var orderId = Guid.NewGuid();
        var initialCorrelationId = $"saga-order-{orderId:N}";
        var command = new CreateOrderCommand(orderId, "cust-42", 199.99m);

        // Act: Kick off the saga with initial command
        var initResult = await publisher.PublishAsync(command, new MessagePublishOptions
        {
            CorrelationId = initialCorrelationId
        }, CancellationToken.None);
        initResult.IsSuccess.Should().BeTrue();

        // Await saga completion
        var completedTask = await Task.WhenAny(audit.SagaCompleted.Task, Task.Delay(5000, CancellationToken.None));
        completedTask.Should().BeSameAs(audit.SagaCompleted.Task, "Saga must complete within 5 seconds");

        // Assert: Causality Graph Integrity
        var steps = audit.Steps.ToList();
        steps.Should().HaveCount(3);

        var step1 = steps.First(s => s.Step == "CreateOrder");
        var step2 = steps.First(s => s.Step == "ProcessPayment");
        var step3 = steps.First(s => s.Step == "FulfillOrder");

        // All steps share the exact root correlation ID
        step1.CorrelationId.Should().Be(initialCorrelationId);
        step2.CorrelationId.Should().Be(initialCorrelationId);
        step3.CorrelationId.Should().Be(initialCorrelationId);

        // Causality chain: step 2 points to step 1; step 3 points to step 2
        step2.CausationId.Should().Be(step1.MessageId);
        step3.CausationId.Should().Be(step2.MessageId);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);
    }

    [MessageType("finance.tick.v1")]
    public sealed record StockTickEvent(string Symbol, decimal Price, long Sequence) : IMessage;

    public sealed class StockTickAggregator
    {
        private long _totalTicksReceived;
        public ConcurrentDictionary<string, List<long>> SequencesBySymbol { get; } = new(StringComparer.Ordinal);
        public long TotalTicksReceived => Interlocked.Read(ref _totalTicksReceived);

        public void Record(string symbol, long sequence)
        {
            Interlocked.Increment(ref _totalTicksReceived);
            SequencesBySymbol.AddOrUpdate(
                symbol,
                _ => new List<long> { sequence },
                (_, list) =>
                {
                    lock (list)
                    {
                        list.Add(sequence);
                    }
                    return list;
                });
        }
    }

    public sealed class StockTickHandler : IMessageHandler<StockTickEvent>
    {
        private readonly StockTickAggregator _aggregator;

        public StockTickHandler(StockTickAggregator aggregator)
        {
            _aggregator = aggregator;
        }

        public ValueTask<Result> HandleAsync(StockTickEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _aggregator.Record(message.Symbol, message.Sequence);
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task Scenario2_HighThroughputShardedFinancialStream_PreservesPartitionOrderAndCompletes()
    {
        // Arrange
        var aggregator = new StockTickAggregator();
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(aggregator);
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());

        services.Configure<InMemoryTransportOptions>(transport =>
        {
            transport.ChannelCapacity = 10000;
        });

        services.Configure<MessageConsumerOptions>(consumerOpt =>
        {
            consumerOpt.MaxConcurrency = 16;
        });

        services.AddMessaging();

        services.AddMessageHandler<StockTickEvent, StockTickHandler>();

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("finance.tick.v1");
        }

        await consumer.StartAsync(CancellationToken.None);

        var symbols = new[] { "AAPL", "MSFT", "GOOG", "AMZN", "NVDA", "TSLA", "META", "NFLX", "AMD", "INTC" };
        int ticksPerSymbol = 100;
        int totalExpectedTicks = symbols.Length * ticksPerSymbol; // 1,000 ticks

        // Act: Stream 100 sequential ticks per symbol concurrently
        await Parallel.ForEachAsync(symbols, new ParallelOptions { MaxDegreeOfParallelism = symbols.Length }, async (symbol, ct) =>
        {
            for (int seq = 0; seq < ticksPerSymbol; seq++)
            {
                var tick = new StockTickEvent(symbol, 100m + (seq * 0.5m), seq);
                var result = await publisher.PublishAsync(tick, new MessagePublishOptions
                {
                    PartitionKey = symbol // Partition by stock symbol
                }, ct);

                result.IsSuccess.Should().BeTrue();
            }
        });

        // Drain consumer
        var timeoutCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        while (aggregator.TotalTicksReceived < totalExpectedTicks && !timeoutCts.IsCancellationRequested)
        {
            await Task.Delay(50, CancellationToken.None);
        }

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);

        // Assert: Zero message loss
        aggregator.TotalTicksReceived.Should().Be(totalExpectedTicks);
        aggregator.SequencesBySymbol.Keys.Should().HaveCount(symbols.Length);

        // Assert: Monotonically increasing sequences per partition
        foreach (var symbol in symbols)
        {
            aggregator.SequencesBySymbol.Should().ContainKey(symbol);
            var seqs = aggregator.SequencesBySymbol[symbol];
            lock (seqs)
            {
                seqs.Should().HaveCount(ticksPerSymbol);
                for (int i = 0; i < ticksPerSymbol; i++)
                {
                    seqs[i].Should().Be(i, $"Ticks for {symbol} must arrive in strict sequence");
                }
            }
        }
    }

    [MessageType("gateway.payload.v1")]
    public sealed record GatewayMessage(string MessageId, string PayloadType, string Body) : IMessage;

    public sealed class GatewayProcessingTracker
    {
        public ConcurrentBag<string> Succeeded { get; } = new();
        public ConcurrentDictionary<string, int> AttemptsPerMessage { get; } = new(StringComparer.Ordinal);
    }

    public sealed class GatewayHandler : IMessageHandler<GatewayMessage>
    {
        private readonly GatewayProcessingTracker _tracker;

        public GatewayHandler(GatewayProcessingTracker tracker)
        {
            _tracker = tracker;
        }

        public ValueTask<Result> HandleAsync(GatewayMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            var attempts = _tracker.AttemptsPerMessage.AddOrUpdate(message.MessageId, 1, (_, count) => count + 1);

            switch (message.PayloadType)
            {
                case "healthy":
                    _tracker.Succeeded.Add(message.MessageId);
                    return ValueTask.FromResult(Result.Success());

                case "transient":
                    // Fails on attempt 1, succeeds on attempt 2
                    if (attempts < 2)
                    {
                        return ValueTask.FromResult(Result.Failure(Error.Failure("Gateway.NetworkTimeout", "Temporary cloud gateway timeout")));
                    }
                    _tracker.Succeeded.Add(message.MessageId);
                    return ValueTask.FromResult(Result.Success());

                case "poison":
                default:
                    // Fails permanently on all attempts
                    return ValueTask.FromResult(Result.Failure(Error.Validation("Gateway.PoisonPayload", "Unrecoverable semantic validation error")));
            }
        }
    }

    [Fact]
    public async Task Scenario3_ResilientCloudGateway_HandlesMixOfHealthyFlakyAndPoisonMessages()
    {
        // Arrange
        var tracker = new GatewayProcessingTracker();
        var mockDlq = Substitute.For<IDeadLetterQueue>();
        mockDlq.ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<DeadLetterReason>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>())
            .Returns(new ValueTask<Result>(Result.Success()));

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(tracker);
        services.AddSingleton(mockDlq);
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(
            new System.Text.Json.Serialization.Metadata.DefaultJsonTypeInfoResolver());

        services.AddMessaging(options =>
        {
            options.AddRetry(retry =>
            {
                retry.MaxRetries = 3;
                retry.InitialDelay = TimeSpan.FromMilliseconds(10);
                retry.MaxDelay = TimeSpan.FromMilliseconds(50);
            });
        });

        services.AddMessageHandler<GatewayMessage, GatewayHandler>();

        var sp = services.BuildServiceProvider();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var consumer = sp.GetRequiredService<IMessageConsumer>();

        if (consumer is MessageConsumer concreteConsumer)
        {
            concreteConsumer.AddDestination("gateway.payload.v1");
        }

        await consumer.StartAsync(CancellationToken.None);

        var healthy = new GatewayMessage("msg-healthy-1", "healthy", "{\"ok\":true}");
        var transient = new GatewayMessage("msg-transient-2", "transient", "{\"retryable\":true}");
        var poison = new GatewayMessage("msg-poison-3", "poison", "{\"fatal\":true}");

        // Act: Publish all 3
        var res1 = await publisher.PublishAsync(healthy, cancellationToken: CancellationToken.None);
        var res2 = await publisher.PublishAsync(transient, cancellationToken: CancellationToken.None);
        var res3 = await publisher.PublishAsync(poison, cancellationToken: CancellationToken.None);

        res1.IsSuccess.Should().BeTrue();
        res2.IsSuccess.Should().BeTrue();
        res3.IsSuccess.Should().BeTrue();

        // Wait for retry cycle and consumer processing
        await Task.Delay(500, CancellationToken.None);

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync(CancellationToken.None);

        // Assert: Healthy succeeded on first try
        tracker.Succeeded.Should().Contain("msg-healthy-1");
        tracker.AttemptsPerMessage["msg-healthy-1"].Should().Be(1);

        // Assert: Transient succeeded after retry
        tracker.Succeeded.Should().Contain("msg-transient-2");
        tracker.AttemptsPerMessage["msg-transient-2"].Should().Be(2);

        // Assert: Poison exhausted retries (1 original + 3 retries = 4 attempts) and routed to DLQ
        tracker.AttemptsPerMessage["msg-poison-3"].Should().Be(4);
        tracker.Succeeded.Should().NotContain("msg-poison-3");

        await mockDlq.Received(1).ForwardRawToDeadLetterAsync(
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Is<DeadLetterReason>(r => r.ReasonCode == "Gateway.PoisonPayload"),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<CancellationToken>());
    }
}
