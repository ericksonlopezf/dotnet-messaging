// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Concurrency;

[Collection("NonParallelStressCollection")]
[Trait("Category", "Concurrency")]
public class CoreRemediationEmpiricalChallengeTests
{
    #region Fix 1: Default NackRequeue

    [Fact]
    public void Fix1_MessageConsumerOptions_DefaultUnhandledFailureAckResult_IsNackRequeue()
    {
        var options = new MessageConsumerOptions();
        options.UnhandledFailureAckResult.Should().Be(
            TransportAckResult.NackRequeue,
            "Default UnhandledFailureAckResult must be NackRequeue to prevent silent message loss");
    }

    [Fact]
    public async Task Fix1_UnhandledFunctionalAndExceptionFailures_AlwaysReturnNackRequeue()
    {
        var transport = Substitute.For<IMessageTransport>();
        var dispatcher = Substitute.For<IMessageDispatcher>();
        var scopeFactory = Substitute.For<IServiceScopeFactory>();
        var scope = Substitute.For<IServiceScope>();
        var sp = Substitute.For<IServiceProvider>();

        scope.ServiceProvider.Returns(sp);
        scopeFactory.CreateScope().Returns(scope);

        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? callback = null;
        await transport.SubscribeAsync(
            "orders",
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => callback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>());

        var consumer = new MessageConsumer(
            transport,
            dispatcher,
            scopeFactory,
            subscribedDestinations: new[] { "orders" });

        await consumer.StartAsync();
        callback.Should().NotBeNull();

        // 1. Functional failure without DLQ returns NackRequeue
        dispatcher.DispatchAsync(
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<IServiceProvider>(),
            Arg.Any<CancellationToken>())
            .Returns(new ValueTask<EricksonLopez.Result.Result>(EricksonLopez.Result.Result.Failure(Error.Validation("ERR", "Functional failure"))));

        var ack1 = await callback!(new byte[] { 1 }, TransportMessageMetadata.Create("test.type"), CancellationToken.None);
        ack1.Should().Be(TransportAckResult.NackRequeue);

        // 2. Exception thrown during dispatch returns NackRequeue
        dispatcher.DispatchAsync(
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<IServiceProvider>(),
            Arg.Any<CancellationToken>())
            .Returns<ValueTask<EricksonLopez.Result.Result>>(_ => throw new InvalidOperationException("Simulated crash"));

        var ack2 = await callback(new byte[] { 2 }, TransportMessageMetadata.Create("test.type"), CancellationToken.None);
        ack2.Should().Be(TransportAckResult.NackRequeue);

        // 3. Stress test: 200 concurrent failures across threads
        const int ops = 200;
        var tasks = new Task<TransportAckResult>[ops];
        for (int i = 0; i < ops; i++)
        {
            tasks[i] = callback(new byte[] { (byte)(i % 256) }, TransportMessageMetadata.Create("test.type"), CancellationToken.None).AsTask();
        }

        var results = await Task.WhenAll(tasks);
        results.Should().AllSatisfy(r => r.Should().Be(TransportAckResult.NackRequeue));
        results.Should().NotContain(TransportAckResult.Ack);
    }

    #endregion

    #region Fix 5: Modulo Arithmetic on long.MinValue (CONC-04)

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(4)]
    [InlineData(7)]
    [InlineData(16)]
    [InlineData(64)]
    [InlineData(128)]
    public void Fix5_InMemoryMessageTransport_RoundRobinCounterAtLongMinValue_ZeroOverflow(int partitionCount)
    {
        var transport = new InMemoryMessageTransport();
        var counterField = typeof(InMemoryMessageTransport).GetField("_roundRobinCounter", BindingFlags.NonPublic | BindingFlags.Instance);
        counterField.Should().NotBeNull();

        // Set counter to long.MaxValue so the next increment overflows into long.MinValue
        counterField!.SetValue(transport, long.MaxValue);

        // Calling GetPartitionIndex with null/empty partitionKey invokes Interlocked.Increment
        Action act1 = () =>
        {
            var index = transport.GetPartitionIndex(null, partitionCount);
            index.Should().BeInRange(0, partitionCount - 1);
        };
        act1.Should().NotThrow<OverflowException>();

        // Directly set counter to long.MinValue
        counterField.SetValue(transport, long.MinValue);
        Action act2 = () =>
        {
            var index = transport.GetPartitionIndex(string.Empty, partitionCount);
            index.Should().BeInRange(0, partitionCount - 1);
        };
        act2.Should().NotThrow<OverflowException>();
    }

    [Fact]
    public async Task Fix5_InMemoryMessageTransport_ConcurrentWraparoundStress_ZeroOverflow()
    {
        var transport = new InMemoryMessageTransport();
        var counterField = typeof(InMemoryMessageTransport).GetField("_roundRobinCounter", BindingFlags.NonPublic | BindingFlags.Instance);
        counterField!.SetValue(transport, long.MaxValue - 5000);

        const int ops = 50000;
        const int partitionCount = 8;
        var exceptions = new ConcurrentBag<Exception>();

        await Parallel.ForAsync(0, ops, new ParallelOptions { MaxDegreeOfParallelism = 16 }, (i, ct) =>
        {
            try
            {
                var idx = transport.GetPartitionIndex(null, partitionCount);
                if (idx < 0 || idx >= partitionCount)
                {
                    exceptions.Add(new ArgumentOutOfRangeException(nameof(partitionCount), $"Partition index {idx} out of range [0, {partitionCount - 1}]"));
                }
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
            return ValueTask.CompletedTask;
        });

        exceptions.Should().BeEmpty();
    }

    #endregion

    #region Fix 6: Dynamic Handler Registration Race Condition (CONC-01)

    public sealed record TestRaceMessage(string Data) : IMessage;

    public sealed class TestRaceHandler : IMessageHandler<TestRaceMessage>
    {
        public ValueTask<EricksonLopez.Result.Result> HandleAsync(TestRaceMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
        }
    }

    [Fact]
    public async Task Fix6_DefaultMessageDispatcher_ConcurrentDispatchAndRegister_ZeroInvalidOperationException()
    {
        var serializer = Substitute.For<IMessageSerializer>();
        serializer.Deserialize(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<Type>())
            .Returns(new TestRaceMessage("test"));

        var dispatcher = new DefaultMessageDispatcher(serializer);
        var services = new ServiceCollection();
        services.AddSingleton<TestRaceHandler>();
        var sp = services.BuildServiceProvider();

        // Pre-register an initial handler for "order.created"
        dispatcher.RegisterHandler<TestRaceMessage, TestRaceHandler>("order.created");

        var exceptions = new ConcurrentBag<Exception>();
        var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));

        // 8 reader tasks dispatching concurrently
        var readerTasks = new Task[8];
        for (int r = 0; r < readerTasks.Length; r++)
        {
            readerTasks[r] = Task.Run(async () =>
            {
                var meta = TransportMessageMetadata.Create("order.created");
                var payload = new byte[] { 1 };
                while (!cts.Token.IsCancellationRequested)
                {
                    try
                    {
                        var res = await dispatcher.DispatchAsync("order.created", payload, meta, sp, cts.Token);
                        if (!res.IsSuccess)
                        {
                            exceptions.Add(new InvalidOperationException($"Dispatch failed: {res.Error.Description}"));
                        }
                    }
                    catch (OperationCanceledException) { }
                    catch (Exception ex)
                    {
                        exceptions.Add(ex);
                    }
                }
            });
        }

        // 4 writer tasks registering handlers concurrently
        var writerTasks = new Task[4];
        for (int w = 0; w < writerTasks.Length; w++)
        {
            int writerId = w;
            writerTasks[w] = Task.Run(() =>
            {
                int count = 0;
                while (!cts.Token.IsCancellationRequested)
                {
                    try
                    {
                        var typeName = $"dynamic.type.{writerId}.{count++}";
                        dispatcher.RegisterHandler<TestRaceMessage, TestRaceHandler>(typeName);

                        // Also re-register on "order.created"
                        dispatcher.RegisterHandler<TestRaceMessage, TestRaceHandler>("order.created");
                    }
                    catch (Exception ex)
                    {
                        exceptions.Add(ex);
                    }
                }
            });
        }

        await Task.WhenAll(readerTasks.Concat(writerTasks));
        exceptions.Should().BeEmpty("Concurrent dispatch and dynamic registration must never throw InvalidOperationException or corrupt state");
    }

    #endregion

    #region Fix 8: Circuit Breaker Half-Open Throttling

    [Fact]
    public async Task Fix8_CircuitBreaker_HalfOpenState_AllowsExactlyOneProbe_FastFailsConcurrentRequests()
    {
        var options = Options.Create(new CircuitBreakerOptions
        {
            FailureThreshold = 1,
            BreakDuration = TimeSpan.FromMilliseconds(50),
            SamplingDuration = TimeSpan.FromSeconds(1)
        });

        var middleware = new CircuitBreakerMiddleware(options);
        var metadata = TransportMessageMetadata.Create("test");
        var sp = new ServiceCollection().BuildServiceProvider();
        var context = new MessageContext(metadata, sp);

        // 1. Force the circuit into OPEN state by recording 1 failure
        var failResult = await middleware.InvokeAsync(
            context,
            (ctx, ct) => ValueTask.FromResult(EricksonLopez.Result.Result.Failure(Error.Failure("FAIL", "Trip circuit"))),
            CancellationToken.None);
        failResult.IsSuccess.Should().BeFalse();

        // 2. Wait for break duration to expire so state transitions to HalfOpen upon next call
        await Task.Delay(80);

        // 3. Launch 50 concurrent requests simultaneously
        const int concurrentRequests = 50;
        var probeExecutedCount = 0;
        var probeStartTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var proceedTcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = new Task<EricksonLopez.Result.Result>[concurrentRequests];
        for (int i = 0; i < concurrentRequests; i++)
        {
            tasks[i] = Task.Run(async () =>
            {
                return await middleware.InvokeAsync(
                    context,
                    async (ctx, ct) =>
                    {
                        Interlocked.Increment(ref probeExecutedCount);
                        probeStartTcs.TrySetResult(true);
                        // Hold the probe in flight so other concurrent requests see half-open probe in flight
                        await proceedTcs.Task;
                        return EricksonLopez.Result.Result.Success();
                    },
                    CancellationToken.None);
            });
        }

        // Wait until the single trial probe has entered the downstream delegate
        await probeStartTcs.Task;

        // Give concurrent tasks time to hit the circuit breaker and be fast-failed
        await Task.Delay(50);

        // Allow the trial probe to finish successfully
        proceedTcs.TrySetResult(true);
        var results = await Task.WhenAll(tasks);

        // Verify:
        // Exactly ONE request executed the downstream delegate as the probe trial!
        probeExecutedCount.Should().Be(1, "Exactly one trial probe must execute in HALF-OPEN state");

        var successes = 0;
        var fastFails = 0;
        foreach (var r in results)
        {
            if (r.IsSuccess)
            {
                successes++;
            }
            else if (r.Error.Code == "Messaging.CircuitBreaker.Open")
            {
                fastFails++;
            }
        }

        successes.Should().Be(1, "The single trial probe should succeed");
        fastFails.Should().Be(concurrentRequests - 1, "All concurrent requests during probe execution must be fast-failed");
    }

    #endregion

    #region Fix 9: In-Memory Delivery Count Increments

    [Fact]
    public async Task Fix9_InMemoryMessageTransport_NackRequeue_IncrementsDeliveryCountMonotonically()
    {
        var transport = new InMemoryMessageTransport();
        var observedDeliveryCounts = new List<string?>();
        var deliveryCountGate = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int deliveryAttempt = 0;

        await transport.SubscribeAsync(
            "orders.process",
            (payload, metadata, ct) =>
            {
                int attempt = Interlocked.Increment(ref deliveryAttempt);
                string? countHeader = null;
                metadata.Headers?.TryGetValue("delivery-count", out countHeader);
                observedDeliveryCounts.Add(countHeader);

                if (attempt < 4)
                {
                    return ValueTask.FromResult(TransportAckResult.NackRequeue);
                }

                deliveryCountGate.TrySetResult(true);
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions());

        var metadata = TransportMessageMetadata.Create("order.item");
        var pubResult = await transport.PublishRawAsync("orders.process", new byte[] { 1 }, metadata);
        pubResult.IsSuccess.Should().BeTrue();

        var completed = await Task.WhenAny(deliveryCountGate.Task, Task.Delay(5000));
        completed.Should().BeSameAs(deliveryCountGate.Task, "Message redeliveries should complete within timeout");

        // Delivery 1: initial delivery (null delivery-count)
        // Delivery 2: delivery-count = 2
        // Delivery 3: delivery-count = 3
        // Delivery 4: delivery-count = 4
        observedDeliveryCounts.Count.Should().Be(4);
        observedDeliveryCounts[0].Should().BeNull();
        observedDeliveryCounts[1].Should().Be("2");
        observedDeliveryCounts[2].Should().Be("3");
        observedDeliveryCounts[3].Should().Be("4");

        await transport.DisposeAsync();
    }

    #endregion
}
