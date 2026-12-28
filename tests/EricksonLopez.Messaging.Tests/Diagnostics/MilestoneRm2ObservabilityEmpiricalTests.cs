// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Diagnostics;

using Error = global::EricksonLopez.Result.Error;
using Result = global::EricksonLopez.Result.Result;

[Collection("NonParallelStressCollection")]
[Trait("Category", "EmpiricalChallenge")]
public class MilestoneRm2ObservabilityEmpiricalTests
{
    public sealed record OrderPlacedClassMessage(Guid OrderId);

    public readonly record struct SensorPingStructMessage(int SensorId);

    [MessageType("corp.orders.v1.custom")]
    public sealed record CustomTaggedMessage(string Code);

    private sealed class MetricRecord<T>
    {
        public required string InstrumentName { get; init; }
        public required T Value { get; init; }
        public required Dictionary<string, string?> Tags { get; init; }
    }

    [Fact]
    public void MeterListener_ObservableUpDownCounter_InFlightMessages_TracksAtomicCount()
    {
        // Arrange
        using var listener = new MeterListener();
        var recordedMeasurements = new List<int>();

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName &&
                instrument.Name == "messaging.in_flight.messages")
            {
                l.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<int>((instrument, measurement, tags, state) =>
        {
            recordedMeasurements.Add(measurement);
        });

        listener.Start();

        var initialCount = MessagingDiagnostics.InFlightCount;

        // Act 1: Record baseline
        listener.RecordObservableInstruments();
        recordedMeasurements.Should().Contain(initialCount);
        recordedMeasurements.Clear();

        // Act 2: Increment
        MessagingDiagnostics.IncrementInFlight();
        listener.RecordObservableInstruments();
        recordedMeasurements.Should().Contain(initialCount + 1);
        recordedMeasurements.Clear();

        // Act 3: Decrement
        MessagingDiagnostics.DecrementInFlight();
        listener.RecordObservableInstruments();
        recordedMeasurements.Should().Contain(initialCount);
    }

    [Fact]
    public async Task MeterListener_Verifies_MessageTypeTag_PublishedMessages_ForClassAndStructAndAttributed()
    {
        // Arrange
        using var listener = new MeterListener();
        var publishedRecords = new ConcurrentBag<MetricRecord<long>>();

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName &&
                instrument.Name == "messaging.publish.messages")
            {
                l.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, state) =>
        {
            var tagDict = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                tagDict[tag.Key] = tag.Value?.ToString();
            }
            publishedRecords.Add(new MetricRecord<long>
            {
                InstrumentName = instrument.Name,
                Value = measurement,
                Tags = tagDict
            });
        });

        listener.Start();

        var transport = Substitute.For<IMessageTransport>();
        transport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var serializer = Substitute.For<IMessageSerializer>();
        serializer.Serialize(Arg.Any<object>()).Returns(new byte[] { 1, 2, 3 });

        var publisher = new MessagePublisher(transport, serializer);

        // Act 1: Publish class message
        var classMsg = new OrderPlacedClassMessage(Guid.NewGuid());
        var res1 = await publisher.PublishAsync(classMsg);
        res1.IsSuccess.Should().BeTrue();

        // Act 2: Publish struct message
        var structMsg = new SensorPingStructMessage(42);
        var res2 = await publisher.PublishAsync(structMsg);
        res2.IsSuccess.Should().BeTrue();

        // Act 3: Publish attributed message
        var customMsg = new CustomTaggedMessage("PROMO2026");
        var res3 = await publisher.PublishAsync(customMsg);
        res3.IsSuccess.Should().BeTrue();

        // Assert: All 3 publish operations recorded dimensional tags
        var records = publishedRecords.ToList();
        records.Count.Should().BeGreaterThanOrEqualTo(3);

        var classRecord = records.FirstOrDefault(r =>
            r.Tags.TryGetValue(MessagingDiagnostics.TagMessageType, out var tagVal) &&
            tagVal == nameof(OrderPlacedClassMessage));
        classRecord.Should().NotBeNull();
        classRecord!.Value.Should().Be(1);

        var structRecord = records.FirstOrDefault(r =>
            r.Tags.TryGetValue(MessagingDiagnostics.TagMessageType, out var tagVal) &&
            tagVal == nameof(SensorPingStructMessage));
        structRecord.Should().NotBeNull();
        structRecord!.Value.Should().Be(1);

        var customRecord = records.FirstOrDefault(r =>
            r.Tags.TryGetValue(MessagingDiagnostics.TagMessageType, out var tagVal) &&
            tagVal == "corp.orders.v1.custom");
        customRecord.Should().NotBeNull();
        customRecord!.Value.Should().Be(1);
    }

    [Fact]
    public async Task MeterListener_Verifies_MessageTypeTag_BatchPublish()
    {
        // Arrange
        using var listener = new MeterListener();
        var publishedRecords = new ConcurrentBag<MetricRecord<long>>();

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName &&
                instrument.Name == "messaging.publish.messages")
            {
                l.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, state) =>
        {
            var tagDict = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                tagDict[tag.Key] = tag.Value?.ToString();
            }
            publishedRecords.Add(new MetricRecord<long>
            {
                InstrumentName = instrument.Name,
                Value = measurement,
                Tags = tagDict
            });
        });

        listener.Start();

        var transport = Substitute.For<IMessageTransport>();
        transport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var serializer = Substitute.For<IMessageSerializer>();
        serializer.Serialize(Arg.Any<object>()).Returns(new byte[] { 1, 2, 3 });

        var publisher = new MessagePublisher(transport, serializer);
        var batch = new[]
        {
            new OrderPlacedClassMessage(Guid.NewGuid()),
            new OrderPlacedClassMessage(Guid.NewGuid()),
            new OrderPlacedClassMessage(Guid.NewGuid())
        };

        // Act
        var result = await publisher.PublishBatchAsync(batch);

        // Assert
        result.IsSuccess.Should().BeTrue();
        var record = publishedRecords.FirstOrDefault(r =>
            r.Tags.TryGetValue(MessagingDiagnostics.TagMessageType, out var tagVal) &&
            tagVal == nameof(OrderPlacedClassMessage));

        record.Should().NotBeNull();
        record!.Value.Should().Be(3);
    }

    [Fact]
    public async Task MeterListener_Verifies_MessageTypeTag_ConsumerReceive_Deduplication_And_Tracing()
    {
        // Arrange
        using var listener = new MeterListener();
        var longRecords = new ConcurrentBag<MetricRecord<long>>();
        var doubleRecords = new ConcurrentBag<MetricRecord<double>>();

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName)
            {
                l.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, state) =>
        {
            var tagDict = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                tagDict[tag.Key] = tag.Value?.ToString();
            }
            longRecords.Add(new MetricRecord<long>
            {
                InstrumentName = instrument.Name,
                Value = measurement,
                Tags = tagDict
            });
        });

        listener.SetMeasurementEventCallback<double>((instrument, measurement, tags, state) =>
        {
            var tagDict = new Dictionary<string, string?>(StringComparer.Ordinal);
            foreach (var tag in tags)
            {
                tagDict[tag.Key] = tag.Value?.ToString();
            }
            doubleRecords.Add(new MetricRecord<double>
            {
                InstrumentName = instrument.Name,
                Value = measurement,
                Tags = tagDict
            });
        });

        listener.Start();

        // 1. TracingMiddleware with success
        var tracingMiddleware = new TracingMiddleware();
        var metadata = TransportMessageMetadata.Create(
            messageType: "AuditAlertNotification",
            correlationId: Guid.NewGuid().ToString("N"));

        var services = new ServiceCollection().BuildServiceProvider();
        var context = new MessageContext(metadata, services);

        var resSuccess = await tracingMiddleware.InvokeAsync(
            context,
            (ctx, ct) => ValueTask.FromResult(Result.Success()),
            CancellationToken.None);
        resSuccess.IsSuccess.Should().BeTrue();

        // Verify duration recorded with message type tag
        doubleRecords.Should().Contain(r =>
            r.InstrumentName == "messaging.process.duration" &&
            r.Tags.GetValueOrDefault(MessagingDiagnostics.TagMessageType) == "AuditAlertNotification" &&
            r.Value >= 0.0);

        // 2. TracingMiddleware with failure result
        var resFailure = await tracingMiddleware.InvokeAsync(
            context,
            (ctx, ct) => ValueTask.FromResult(Result.Failure(Error.Failure("500", "Internal processing error"))),
            CancellationToken.None);
        resFailure.IsFailure.Should().BeTrue();

        longRecords.Should().Contain(r =>
            r.InstrumentName == "messaging.failed.messages" &&
            r.Tags.GetValueOrDefault(MessagingDiagnostics.TagMessageType) == "AuditAlertNotification" &&
            r.Value == 1);

        // 3. MessageDeduplicationMiddleware with duplicate detection
        var dedupeStore = Substitute.For<IMessageDeduplicationStore>();
        dedupeStore.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(false)); // duplicate!

        var dedupeMiddleware = new MessageDeduplicationMiddleware(dedupeStore);
        var resDedupe = await dedupeMiddleware.InvokeAsync(
            context,
            (ctx, ct) => ValueTask.FromResult(Result.Success()),
            CancellationToken.None);
        resDedupe.IsSuccess.Should().BeTrue();

        longRecords.Should().Contain(r =>
            r.InstrumentName == "messaging.deduplicated.messages" &&
            r.Tags.GetValueOrDefault(MessagingDiagnostics.TagMessageType) == "AuditAlertNotification" &&
            r.Value == 1);
    }

    [Fact]
    public async Task InFlight_UnderHighConcurrency_StressHarness_WithFatalExceptions_ZeroLeakage()
    {
        // Arrange
        const int concurrentMessages = 25;
        const int successCount = 10;
        const int exceptionCount = 10;
        const int cancelCount = 5;

        using var listener = new MeterListener();
        var gaugeSamples = new ConcurrentBag<int>();

        listener.InstrumentPublished = (instrument, l) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName &&
                instrument.Name == "messaging.in_flight.messages")
            {
                l.EnableMeasurementEvents(instrument);
            }
        };

        listener.SetMeasurementEventCallback<int>((instrument, measurement, tags, state) =>
        {
            gaugeSamples.Add(measurement);
        });

        listener.Start();

        var initialGlobalInFlight = MessagingDiagnostics.InFlightCount;

        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? consumerCallback = null;

        var transport = Substitute.For<IMessageTransport>();
        transport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => consumerCallback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var barrier = new Barrier(concurrentMessages + 1); // 25 workers + 1 test coordinator thread
        using var releaseGate = new ManualResetEventSlim(false);

        var dispatcher = Substitute.For<IMessageDispatcher>();
        var dispatchIndex = 0;

        dispatcher.DispatchAsync(
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<IServiceProvider>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo => new ValueTask<Result>(Task.Run(async () =>
            {
                var idx = Interlocked.Increment(ref dispatchIndex);

                // Synchronize all 25 workers at the concurrency barrier
                barrier.SignalAndWait();
                releaseGate.Wait();

                await Task.Yield();

                if (idx <= successCount)
                {
                    return Result.Success();
                }

                if (idx <= successCount + exceptionCount)
                {
                    throw new InvalidOperationException($"Adversarial dispatch crash: Worker {idx}");
                }

                throw new OperationCanceledException("Worker cancelled by test");
            })));

        var serviceProvider = new ServiceCollection().BuildServiceProvider();
        var scope = Substitute.For<IServiceScope>();
        scope.ServiceProvider.Returns(serviceProvider);
        var scopeFactory = Substitute.For<IServiceScopeFactory>();
        scopeFactory.CreateScope().Returns(scope);

        var consumer = new MessageConsumer(
            transport,
            dispatcher,
            scopeFactory,
            subscribedDestinations: new[] { "stress.orders.topic" });

        await consumer.StartAsync();
        consumerCallback.Should().NotBeNull();

        // Act: Concurrently launch 25 in-flight dispatches
        var tasks = new Task<TransportAckResult>[concurrentMessages];
        for (var i = 0; i < concurrentMessages; i++)
        {
            var msgPayload = new byte[] { (byte)i };
            var metadata = TransportMessageMetadata.Create(
                messageType: "ConcurrentStressMessage",
                correlationId: Guid.NewGuid().ToString("N"));

            tasks[i] = Task.Run(async () =>
            {
                return await consumerCallback!(msgPayload, metadata, CancellationToken.None);
            });
        }

        // Wait for all 25 workers to reach the barrier (all inside OnRawMessageReceivedAsync)
        barrier.SignalAndWait();

        // Assert: At peak concurrency, exactly 25 messages are in-flight
        consumer.InFlightCount.Should().Be(concurrentMessages);
        MessagingDiagnostics.InFlightCount.Should().Be(initialGlobalInFlight + concurrentMessages);

        // Record observable gauge at peak concurrency
        listener.RecordObservableInstruments();
        gaugeSamples.Should().Contain(initialGlobalInFlight + concurrentMessages);
        gaugeSamples.Clear();

        // Release workers to proceed past peak concurrency
        releaseGate.Set();

        // Await all tasks to finish (including the 10 unhandled exceptions and 5 cancellations)
        var results = await Task.WhenAll(tasks);

        // Assert: Consumer and diagnostics returned to exact zero
        consumer.InFlightCount.Should().Be(0);
        MessagingDiagnostics.InFlightCount.Should().Be(initialGlobalInFlight);

        // Sample observable gauge after completion: must be strictly initialGlobalInFlight (0 leakage)
        listener.RecordObservableInstruments();
        gaugeSamples.Should().Contain(initialGlobalInFlight);

        // Verify ack results match expected handling:
        // 10 successes -> Ack
        // 10 exceptions -> NackRequeue (or DeadLetter if configured)
        // 5 cancellations -> NackRequeue
        results.Count(r => r == TransportAckResult.Ack).Should().Be(successCount);
        results.Count(r => r == TransportAckResult.NackRequeue).Should().Be(exceptionCount + cancelCount);
    }

    [Fact]
    public void MessagingDiagnostics_AtomicConcurrencyStress_ZeroLeakage()
    {
        // Arrange
        const int threads = 100;
        const int iterationsPerThread = 5_000;
        var initialCount = MessagingDiagnostics.InFlightCount;

        // Act: Execute 500,000 paired increments and decrements across 100 parallel tasks
        Parallel.For(0, threads, _ =>
        {
            for (var i = 0; i < iterationsPerThread; i++)
            {
                MessagingDiagnostics.IncrementInFlight();
                MessagingDiagnostics.DecrementInFlight();
            }
        });

        // Assert: Final in-flight count must strictly equal initial count
        MessagingDiagnostics.InFlightCount.Should().Be(initialCount);
    }

    [Fact]
    public async Task MessageConsumer_GracefulShutdown_AwaitsInFlightDrain()
    {
        // Arrange
        var transport = Substitute.For<IMessageTransport>();
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? callback = null;

        transport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => callback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var dispatcher = Substitute.For<IMessageDispatcher>();
        dispatcher.DispatchAsync(
            Arg.Any<string>(),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<TransportMessageMetadata>(),
            Arg.Any<IServiceProvider>(),
            Arg.Any<CancellationToken>())
            .Returns(callInfo => new ValueTask<Result>(Task.Run(async () =>
            {
                await Task.Delay(50);
                return Result.Success();
            })));

        var serviceProvider = new ServiceCollection().BuildServiceProvider();
        var scope = Substitute.For<IServiceScope>();
        scope.ServiceProvider.Returns(serviceProvider);
        var scopeFactory = Substitute.For<IServiceScopeFactory>();
        scopeFactory.CreateScope().Returns(scope);

        var consumer = new MessageConsumer(
            transport,
            dispatcher,
            scopeFactory,
            subscribedDestinations: new[] { "drain.orders.topic" });

        await consumer.StartAsync();
        callback.Should().NotBeNull();

        // Launch 5 slow messages
        var tasks = new List<Task>();
        for (var i = 0; i < 5; i++)
        {
            var meta = TransportMessageMetadata.Create("DrainTestMessage", Guid.NewGuid().ToString("N"));
            tasks.Add(Task.Run(async () => await callback!(new byte[] { 1 }, meta, CancellationToken.None)));
        }

        // Wait brief moment for them to be in-flight
        await Task.Delay(10);
        consumer.InFlightCount.Should().BeGreaterThan(0);

        // Stop receiving and drain
        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();

        // Assert
        consumer.InFlightCount.Should().Be(0);
        await Task.WhenAll(tasks);
    }
}
