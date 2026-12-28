// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Reflection;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Hosting;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Transport;

using Result = global::EricksonLopez.Result.Result;

[Collection("NonParallelStressCollection")]
[Trait("Category", "EmpiricalChallenge")]
public sealed class MilestoneRm2EmpiricalChallengeTests
{
    #region DI-01: Container Registration Order Resilience

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    [InlineData(5)]
    [InlineData(10)]
    public void DI01_MultipleAddMessagingCalls_RetainsExactlyOneTransportAndOneHostedService(int callCount)
    {
        var services = new ServiceCollection();
        services.AddSingleton<IJsonTypeInfoResolver>(new DefaultJsonTypeInfoResolver());

        for (int i = 0; i < callCount; i++)
        {
            services.AddMessaging();
        }

        using var sp = services.BuildServiceProvider();

        // Exactly 1 IMessageTransport registered and resolved as singleton
        var transports = sp.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle("multiple AddMessaging calls must not register duplicate transport descriptors");
        transports[0].Should().BeOfType<InMemoryMessageTransport>();

        // Exactly 1 MessagingConsumerHostedService in IHostedService
        var hostedServices = sp.GetServices<IHostedService>()
            .Where(s => s is MessagingConsumerHostedService)
            .ToList();
        hostedServices.Should().ContainSingle("multiple AddMessaging calls must not register duplicate hosted services");

        // Core singletons resolve without exception
        sp.GetRequiredService<IMessagePublisher>().Should().NotBeNull();
        sp.GetRequiredService<IMessageConsumer>().Should().NotBeNull();
        sp.GetRequiredService<IMessageDispatcher>().Should().NotBeNull();
    }

    [Fact]
    public void DI01_PreRegisteredCustomTransport_NotOverwrittenBySubsequentAddMessagingCalls()
    {
        var services = new ServiceCollection();
        services.AddSingleton<IJsonTypeInfoResolver>(new DefaultJsonTypeInfoResolver());

        var customTransport = Substitute.For<IMessageTransport>();
        services.AddSingleton(customTransport);

        // Call AddMessaging multiple times after pre-registering custom transport
        for (int i = 0; i < 5; i++)
        {
            services.AddMessaging();
        }

        using var sp = services.BuildServiceProvider();
        var transports = sp.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle();
        transports[0].Should().BeSameAs(customTransport, "pre-registered custom transport must take precedence over default InMemory transport");
    }

    #endregion

    #region ARCH-01: InMemoryMessageTransport Segregation & Concurrency

    [Fact]
    public async Task ARCH01_HighConcurrencyStress_50ConcurrentTasks_10000Messages_ZeroLossAndDeterministicPartitioning()
    {
        const int concurrentTasks = 50;
        const int messagesPerTask = 200;
        const int totalExpectedMessages = concurrentTasks * messagesPerTask; // 10,000 messages
        const int partitionCount = 8;
        const string destination = "stress.partitioned.queue";

        using var transport = new InMemoryMessageTransport();
        var receivedCount = 0;
        var receivedMessagesByPartition = new ConcurrentDictionary<int, ConcurrentBag<(string Key, string Id)>>();

        for (int p = 0; p < partitionCount; p++)
        {
            receivedMessagesByPartition[p] = new ConcurrentBag<(string Key, string Id)>();
        }

        var allReceivedSignal = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);

        // Subscribe with 8 partitions
        await transport.SubscribeAsync(
            destination,
            (payload, metadata, ct) =>
            {
                var key = metadata.PartitionKey ?? string.Empty;
                var id = metadata.MessageId;

                // Find which channel partition received this message by inspecting the current router
                var expectedPartition = transport.GetPartitionIndex(metadata.PartitionKey, partitionCount);
                receivedMessagesByPartition[expectedPartition].Add((key, id));

                var current = Interlocked.Increment(ref receivedCount);
                if (current == totalExpectedMessages)
                {
                    allReceivedSignal.TrySetResult(true);
                }

                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = partitionCount });

        // 50 concurrent tasks publishing messages with 20 distinct partition keys
        var publishTasks = new Task[concurrentTasks];
        var exceptions = new ConcurrentBag<Exception>();

        for (int t = 0; t < concurrentTasks; t++)
        {
            var taskIndex = t;
            publishTasks[t] = Task.Run(async () =>
            {
                try
                {
                    for (int m = 0; m < messagesPerTask; m++)
                    {
                        var partitionKey = $"tenant-partition-{((taskIndex * messagesPerTask) + m) % 20}";
                        var messageId = $"msg-{taskIndex}-{m}";
                        var metadata = new TransportMessageMetadata(
                            MessageId: messageId,
                            MessageType: "StressMessage",
                            Timestamp: DateTimeOffset.UtcNow,
                            CorrelationId: $"corr-{taskIndex}",
                            PartitionKey: partitionKey);

                        var result = await transport.PublishRawAsync(
                            destination,
                            new byte[] { (byte)(taskIndex % 256), (byte)(m % 256) },
                            metadata);

                        if (result.IsFailure)
                        {
                            exceptions.Add(new InvalidOperationException($"Publish failed: {result.Error.Description}"));
                        }
                    }
                }
                catch (Exception ex)
                {
                    exceptions.Add(ex);
                }
            });
        }

        await Task.WhenAll(publishTasks);
        exceptions.Should().BeEmpty("all 50 concurrent publish tasks must complete without exceptions");

        // Wait up to 30 seconds for all 10,000 messages to be processed by consumer channels
        var completed = await Task.WhenAny(allReceivedSignal.Task, Task.Delay(30000));
        completed.Should().BeSameAs(allReceivedSignal.Task, $"all {totalExpectedMessages} messages must be received (observed: {receivedCount})");
        receivedCount.Should().Be(totalExpectedMessages);

        // Verify deterministic partition routing:
        // Every single message with partitionKey K must be assigned to exactly 1 partition index!
        var keyToPartitionMap = new Dictionary<string, int>();
        for (int p = 0; p < partitionCount; p++)
        {
            foreach (var (key, _) in receivedMessagesByPartition[p])
            {
                if (keyToPartitionMap.TryGetValue(key, out var assignedPartition))
                {
                    assignedPartition.Should().Be(p, $"messages with partition key '{key}' must always route to the exact same partition index");
                }
                else
                {
                    keyToPartitionMap[key] = p;
                }
            }
        }

        // All 20 partition keys must be represented
        keyToPartitionMap.Count.Should().Be(20, "all 20 partition keys must have been processed");
    }

    [Fact]
    public void ARCH01_PartitionRouter_DeterministicHashing_And_ThreadStaticHook_Isolation()
    {
        long counter = 0;
        const int partitions = 16;

        // 1. Edge case hashing: Int.MinValue and Int.MaxValue
        try
        {
            InMemoryPartitionRouter.HashCodeProviderForTesting = _ => int.MinValue;
            var idxMin = InMemoryPartitionRouter.GetPartitionIndex(ref counter, "min-hash-key", partitions);
            idxMin.Should().Be(0, "int.MinValue must be safely clamped to zero without ArithmeticException");

            InMemoryPartitionRouter.HashCodeProviderForTesting = _ => int.MaxValue;
            var idxMax = InMemoryPartitionRouter.GetPartitionIndex(ref counter, "max-hash-key", partitions);
            idxMax.Should().Be(int.MaxValue % partitions);

            InMemoryPartitionRouter.HashCodeProviderForTesting = _ => -42;
            var idxNeg = InMemoryPartitionRouter.GetPartitionIndex(ref counter, "neg-hash-key", partitions);
            idxNeg.Should().Be(42 % partitions);
        }
        finally
        {
            InMemoryPartitionRouter.HashCodeProviderForTesting = null;
        }

        // 2. ThreadStatic isolation test: Hook in Thread A must NOT affect Thread B
        var threadACompleted = new ManualResetEventSlim(false);
        var threadBVerified = new ManualResetEventSlim(false);
        int threadBResult = -1;

        var threadA = new Thread(() =>
        {
            InMemoryPartitionRouter.HashCodeProviderForTesting = _ => 999;
            threadACompleted.Set();

            // Keep Thread A alive until Thread B finishes verification
            threadBVerified.Wait(5000);
            InMemoryPartitionRouter.HashCodeProviderForTesting = null;
        });

        var threadB = new Thread(() =>
        {
            threadACompleted.Wait(5000);

            // In Thread B, HashCodeProviderForTesting MUST be null (isolated!)
            InMemoryPartitionRouter.HashCodeProviderForTesting.Should().BeNull("ThreadStatic hook must not leak across threads");
            long c = 0;
            threadBResult = InMemoryPartitionRouter.GetPartitionIndex(ref c, "isolation-key", partitions);
            threadBVerified.Set();
        });

        threadA.Start();
        threadB.Start();

        threadA.Join(5000).Should().BeTrue();
        threadB.Join(5000).Should().BeTrue();

        var expectedHash = "isolation-key".GetHashCode(StringComparison.Ordinal);
        if (expectedHash == int.MinValue) expectedHash = 0;
        threadBResult.Should().Be(Math.Abs(expectedHash) % partitions);
    }

    [Fact]
    public async Task ARCH01_DeferredDeliveryCoordinator_TimeProvider_And_ExceptionContainment()
    {
        var logger = Substitute.For<ILogger>();
        var publishedMessages = new List<string>();

        Func<string, ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<Result>> publishFunc =
            (dest, payload, meta, ct) =>
            {
                if (meta.MessageId == "fail-msg")
                {
                    throw new InvalidOperationException("Simulated transport failure during deferred delivery");
                }

                publishedMessages.Add(meta.MessageId);
                return ValueTask.FromResult(Result.Success());
            };

        var coordinator = new InMemoryDeferredDeliveryCoordinator(TimeProvider.System, logger, publishFunc);

        // 1. Successful deferred delivery after short delay
        var metaOk = new TransportMessageMetadata("ok-msg", "TestMsg", DateTimeOffset.UtcNow, "corr-1");
        await coordinator.ExecuteDeferredDeliveryAsync("dest.queue", new byte[] { 1 }, metaOk, TimeSpan.FromMilliseconds(5), CancellationToken.None);
        publishedMessages.Should().Contain("ok-msg");

        // 2. Throwing deferred delivery: Exception caught and logged, does not bubble up
        var metaFail = new TransportMessageMetadata("fail-msg", "TestMsg", DateTimeOffset.UtcNow, "corr-2");
        var act = () => coordinator.ExecuteDeferredDeliveryAsync("dest.queue", new byte[] { 2 }, metaFail, TimeSpan.Zero, CancellationToken.None);
        await act.Should().NotThrowAsync("coordinator must contain and log exceptions without leaking unhandled tasks");
    }

    [Fact]
    public async Task ARCH01_MessageProcessor_NackRequeue_LivelockDelay_And_DeliveryCountIncrement()
    {
        var logger = NullLogger.Instance;
        var processor = new InMemoryMessageProcessor(logger);
        var channel = Channel.CreateUnbounded<InMemoryMessageTransport.InMemoryPacket>();

        // Case 1: First NackRequeue on message without delivery headers -> sets delivery-count=2
        var meta1 = new TransportMessageMetadata("requeue-1", "TestMsg", DateTimeOffset.UtcNow, "corr-1");
        var packet1 = new InMemoryMessageTransport.InMemoryPacket(new byte[] { 10 }, meta1);

        var sw = Stopwatch.StartNew();
        await processor.ProcessMessageAsync(
            channel,
            (p, m, ct) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            packet1,
            CancellationToken.None);
        sw.Stop();

        // Livelock delay of 100ms must have been awaited
        sw.ElapsedMilliseconds.Should().BeGreaterThanOrEqualTo(75, "livelock prevention delay must be applied before requeuing");

        channel.Reader.TryRead(out var requeued1).Should().BeTrue();
        requeued1.Metadata.Headers.Should().NotBeNull();
        requeued1.Metadata.Headers!["delivery-count"].Should().Be("2");
        requeued1.Metadata.Headers!["x-delivery-count"].Should().Be("2");

        // Case 2: Subsequent NackRequeue with delivery-count=5 -> increments to 6
        var headers2 = new Dictionary<string, string> { { "delivery-count", "5" } };
        var meta2 = new TransportMessageMetadata("requeue-2", "TestMsg", DateTimeOffset.UtcNow, "corr-2", Headers: headers2);
        var packet2 = new InMemoryMessageTransport.InMemoryPacket(new byte[] { 20 }, meta2);

        await processor.ProcessMessageAsync(
            channel,
            (p, m, ct) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            packet2,
            CancellationToken.None);

        channel.Reader.TryRead(out var requeued2).Should().BeTrue();
        requeued2.Metadata.Headers.Should().NotBeNull();
        requeued2.Metadata.Headers!["delivery-count"].Should().Be("6");
        requeued2.Metadata.Headers!["x-delivery-count"].Should().Be("6");
    }

    [Fact]
    [System.Diagnostics.CodeAnalysis.UnconditionalSuppressMessage("Trimming", "IL2075", Justification = "Empirical challenge for reflection compatibility")]
    public void ARCH01_ReflectionInvariants_AllPrivateMembersRemainAccessibleAndFunctional()
    {
        var transport = new InMemoryMessageTransport();
        var transportType = typeof(InMemoryMessageTransport);

        // 1. _roundRobinCounter field exists and can be manipulated
        var counterField = transportType.GetField("_roundRobinCounter", BindingFlags.NonPublic | BindingFlags.Instance);
        counterField.Should().NotBeNull("_roundRobinCounter field must exist for backwards compatibility");
        var val = (long)counterField!.GetValue(transport)!;
        val.Should().Be(-1);
        counterField.SetValue(transport, 100L);
        ((long)counterField.GetValue(transport)!).Should().Be(100L);

        // 2. _subscriptions field exists and is ConcurrentDictionary
        var subsField = transportType.GetField("_subscriptions", BindingFlags.NonPublic | BindingFlags.Instance);
        subsField.Should().NotBeNull("_subscriptions field must exist for backwards compatibility");
        var subsVal = subsField!.GetValue(transport);
        subsVal.Should().NotBeNull();

        // 3. GetPartitionIndex method exists and is callable
        var getPartitionMethod = transportType.GetMethod("GetPartitionIndex", BindingFlags.NonPublic | BindingFlags.Instance);
        getPartitionMethod.Should().NotBeNull("GetPartitionIndex method must exist for backwards compatibility");
        var pIndex = (int)getPartitionMethod!.Invoke(transport, new object?[] { "test-key", 4 })!;
        pIndex.Should().BeInRange(0, 3);

        // 4. ExecuteDeferredDeliveryAsync method exists
        var deferredMethod = transportType.GetMethod("ExecuteDeferredDeliveryAsync", BindingFlags.NonPublic | BindingFlags.Instance);
        deferredMethod.Should().NotBeNull("ExecuteDeferredDeliveryAsync method must exist for backwards compatibility");

        // 5. ProcessMessageAsync method exists
        var processMethod = transportType.GetMethod("ProcessMessageAsync", BindingFlags.NonPublic | BindingFlags.Instance);
        processMethod.Should().NotBeNull("ProcessMessageAsync method must exist for backwards compatibility");

        // 6. InMemoryPacket nested struct exists with Payload and Metadata
        var nestedPacketType = transportType.GetNestedType("InMemoryPacket", BindingFlags.NonPublic);
        nestedPacketType.Should().NotBeNull("InMemoryPacket nested record struct must exist for backwards compatibility");
    }

    #endregion

    #region HOST-01: Health Check Liveness and Readiness Specialization

    [Fact]
    public async Task HOST01_HealthCheck_LivenessMode_VerifiesVitalityWithoutInvokingTransportReadiness()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<IMessageTransport, ITransportReadinessCheck>();
        var readinessMock = (ITransportReadinessCheck)transport;

        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Liveness,
            RequirePublisher = true
        });

        var healthCheck = new MessagingHealthCheck(publisher, transport, null, options);
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("alive");

        // Transport readiness check must NOT be invoked in liveness mode
        await readinessMock.DidNotReceive().CheckReadinessAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HOST01_HealthCheck_ReadinessMode_QueriesTransportReadinessCheck()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<IMessageTransport, ITransportReadinessCheck>();
        var readinessMock = (ITransportReadinessCheck)transport;

        readinessMock.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Healthy("Broker connected.")));

        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Readiness,
            ValidateTransportReadiness = true
        });

        var healthCheck = new MessagingHealthCheck(publisher, transport, null, options);
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext());

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Be("Broker connected.");
        await readinessMock.Received(1).CheckReadinessAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HOST01_HealthCheck_AutoMode_InfersModeFromRegistrationTags()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<IMessageTransport, ITransportReadinessCheck>();
        var readinessMock = (ITransportReadinessCheck)transport;

        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Auto
        });

        var healthCheck = new MessagingHealthCheck(publisher, transport, null, options);

        // 1. Tag "live" -> invokes liveness (readiness check not called)
        var liveContext = new HealthCheckContext
        {
            Registration = new HealthCheckRegistration("test-live", healthCheck, null, new[] { "live" })
        };
        var liveResult = await healthCheck.CheckHealthAsync(liveContext);
        liveResult.Status.Should().Be(HealthStatus.Healthy);
        await readinessMock.DidNotReceive().CheckReadinessAsync(Arg.Any<CancellationToken>());

        // 2. Tag "ready" -> invokes readiness
        readinessMock.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Healthy("Ready!")));
        var readyContext = new HealthCheckContext
        {
            Registration = new HealthCheckRegistration("test-ready", healthCheck, null, new[] { "ready" })
        };
        var readyResult = await healthCheck.CheckHealthAsync(readyContext);
        readyResult.Status.Should().Be(HealthStatus.Healthy);
        await readinessMock.Received(1).CheckReadinessAsync(Arg.Any<CancellationToken>());
    }

    #endregion

    #region OBS-01 / OBS-02: OpenTelemetry Diagnostic Metrics

    [Fact]
    public void OBS01_CreateMessageTypeTags_StackAllocatedTagList_ContainsStandardMessageTypeTag()
    {
        var tags = MessagingDiagnostics.CreateMessageTypeTags("OrderSubmittedEvent");
        tags.Count.Should().Be(1);
        tags[0].Key.Should().Be(MessagingDiagnostics.TagMessageType);
        tags[0].Value.Should().Be("OrderSubmittedEvent");
    }

    [Fact]
    public void OBS02_InFlightMessages_AtomicInterlockedMethods_AccuratelyTrackInFlightCount()
    {
        var initialCount = MessagingDiagnostics.InFlightCount;

        // Perform concurrent increments and decrements
        const int ops = 5000;
        Parallel.For(0, ops, _ => MessagingDiagnostics.IncrementInFlight());
        MessagingDiagnostics.InFlightCount.Should().Be(initialCount + ops);

        Parallel.For(0, ops, _ => MessagingDiagnostics.DecrementInFlight());
        MessagingDiagnostics.InFlightCount.Should().Be(initialCount);

        // Instrument is observable and bound
        MessagingDiagnostics.InFlightMessages.Should().NotBeNull();
        MessagingDiagnostics.InFlightMessages.Name.Should().Be("messaging.in_flight.messages");
    }

    #endregion
}
