// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.Logging;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Events.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialEventsTests
{
    private sealed record LedgerPostedEvent(Guid AccountId, decimal Amount) : IIntegrationEvent
    {
        public EricksonLopez.Events.Identifiers.EventId Id { get; init; } = EricksonLopez.Events.Identifiers.EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    private sealed class CapturingLogger : ILogger<MessagingEventPublisher>
    {
        public readonly ConcurrentQueue<(LogLevel Level, string Message)> Entries = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Enqueue((logLevel, formatter(state, exception)));
    }

    [Fact]
    public async Task PublishAsync_WithEventId_PreservesOriginalEventIdInMessagePublishOptions()
    {
        // Covers ELM-ADV-057 & INV-21
        var publisher = Substitute.For<IMessagePublisher>();
        MessagePublishOptions? capturedOptions = null;

        publisher.PublishAsync(
            Arg.Any<LedgerPostedEvent>(),
            Arg.Do<MessagePublishOptions?>(o => capturedOptions = o),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(EricksonLopez.Result.Result.Success()));

        var sut = new MessagingEventPublisher(publisher);
        var evt = new LedgerPostedEvent(Guid.NewGuid(), 1250.75m);

        await sut.PublishAsync(evt);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().Be(evt.Id.Value.ToString("N"));

        // Default/empty EventId (Guid.Empty) leaves MessageId null so TransportMessageMetadata generates UUIDv7
        var emptyIdEvt = new LedgerPostedEvent(Guid.NewGuid(), 10m) { Id = default };
        await sut.PublishAsync(emptyIdEvt);
        capturedOptions!.MessageId.Should().BeNull();
    }

    [Fact]
    public async Task PublishAsync_WhenThrowOnFailureFalseAndTransportFails_EmitsErrorLogMetricAndFailureCallback()
    {
        // Covers ELM-ADV-056 & INV-21
        var publisher = Substitute.For<IMessagePublisher>();
        var failure = EricksonLopez.Result.Error.Failure("Broker.Down", "Connection refused");
        publisher.PublishAsync(Arg.Any<LedgerPostedEvent>(), Arg.Any<MessagePublishOptions?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(EricksonLopez.Result.Result.Failure(failure)));

        var logger = new CapturingLogger();
        IEvent? callbackEvent = null;
        EricksonLopez.Result.Error? callbackError = null;

        long metricIncrements = 0;
        var observedTags = new System.Collections.Concurrent.ConcurrentDictionary<string, object?>();
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == "EricksonLopez.Messaging" &&
                instrument.Meter.Version == "3.0.0" &&
                instrument.Name == "messaging.events.publish_failed" &&
                instrument.Unit == "{event}" &&
                !string.IsNullOrWhiteSpace(instrument.Description))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            bool isTargetEvent = false;
            foreach (var tag in tags)
            {
                if (tag.Key == "messaging.event.type" && Equals(tag.Value, "LedgerPostedEvent"))
                {
                    isTargetEvent = true;
                    break;
                }
            }

            if (isTargetEvent)
            {
                Interlocked.Add(ref metricIncrements, measurement);
                foreach (var tag in tags)
                {
                    observedTags[tag.Key] = tag.Value;
                }
            }
        });
        meterListener.Start();

        var options = new MessagingEventsOptions
        {
            ThrowOnFailure = false,
            OnPublishFailed = (ev, err) =>
            {
                callbackEvent = ev;
                callbackError = err;
            }
        };

        using var activity = new Activity("events-bridge-test").Start();
        var sut = new MessagingEventPublisher(publisher, options, logger);
        var evt = new LedgerPostedEvent(Guid.NewGuid(), 500m);

        await sut.PublishAsync(evt);

        activity.Status.Should().Be(ActivityStatusCode.Error);
        activity.StatusDescription.Should().Be("Broker.Down");
        observedTags.Should().ContainKey("messaging.event.type").WhoseValue.Should().Be("LedgerPostedEvent");
        observedTags.Should().ContainKey("error.type").WhoseValue.Should().Be("Broker.Down");
        logger.Entries.Should().ContainSingle();
        logger.Entries.TryPeek(out var log).Should().BeTrue();
        log.Level.Should().Be(LogLevel.Error);
        log.Message.Should().Contain("Broker.Down");
        callbackEvent.Should().BeSameAs(evt);
        callbackError.Should().Be(failure);
        Interlocked.Read(ref metricIncrements).Should().BeGreaterThanOrEqualTo(1);
    }
}
