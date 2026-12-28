// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Attributes;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Context;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Events.Tests;

[Trait("Category", "Unit")]
public sealed class MessagingEventPublisherTests
{
    private readonly IMessagePublisher _messagePublisher = Substitute.For<IMessagePublisher>();

    private sealed record CustomerCreatedEvent(string CustomerId, string Email) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    [EventName("orders.shipped")]
    [EventVersion(2)]
    private sealed record VersionedOrderShippedEvent(string OrderId) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    private sealed class CustomEventEnvelope<TEvent>(
        EventId id,
        EventType type,
        EventVersion version,
        DateTimeOffset occurredAt,
        TEvent payload,
        EventMetadata metadata) : IEventEnvelope<TEvent>
        where TEvent : IEvent
    {
        public EventId Id { get; } = id;
        public EventType Type { get; } = type;
        public EventVersion Version { get; } = version;
        public DateTimeOffset OccurredAt { get; } = occurredAt;
        public TEvent Payload { get; } = payload;
        public object GetPayload() => Payload;
        public EventMetadata Metadata { get; } = metadata;
    }

    [Fact]
    public void Constructor_WhenMessagePublisherNull_ThrowsArgumentNullException()
    {
        var act = () => new MessagingEventPublisher(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("messagePublisher");
    }

    [Fact]
    public async Task Constructor_WhenOptionsNull_InitializesDefaultOptionsWithThrowOnFailureTrue()
    {
        _messagePublisher.PublishAsync(Arg.Any<CustomerCreatedEvent>(), Arg.Any<MessagePublishOptions?>(), Arg.Any<CancellationToken>())
            .Returns(new ValueTask<EricksonLopez.Result.Result>(EricksonLopez.Result.Result.Failure(Error.Failure("Err", "Fail"))));

        var publisher = new MessagingEventPublisher(_messagePublisher, null);
        var @event = new CustomerCreatedEvent("cust-1", "Alice");

        Func<Task> act = async () => await publisher.PublishAsync(@event);
        await act.Should().ThrowAsync<InvalidOperationException>();
    }

    [Fact]
    public async Task PublishAsync_WhenEventNull_ThrowsArgumentNullException()
    {
        var sut = new MessagingEventPublisher(_messagePublisher);
        Func<Task> act = async () => await sut.PublishAsync<CustomerCreatedEvent>(null!);
        await act.Should().ThrowExactlyAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task PublishAsync_WhenSuccessful_PublishesToMessagePublisher()
    {
        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Result.Success()));

        var sut = new MessagingEventPublisher(_messagePublisher);
        var evt = new CustomerCreatedEvent("CUST-1", "test@domain.com");

        await sut.PublishAsync(evt);

        await _messagePublisher.Received(1).PublishAsync(
            evt,
            Arg.Is<MessagePublishOptions?>(o => o != null && o.Destination == null),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WithDestinationResolver_SetsDestination()
    {
        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Result.Success()));

        var options = new MessagingEventsOptions
        {
            DestinationResolver = t => $"events.{t.Name.ToLowerInvariant()}"
        };

        var sut = new MessagingEventPublisher(_messagePublisher, options);
        var evt = new CustomerCreatedEvent("CUST-1", "test@domain.com");

        await sut.PublishAsync(evt);

        await _messagePublisher.Received(1).PublishAsync(
            evt,
            Arg.Is<MessagePublishOptions?>(opt => opt != null && opt.Destination == "events.customercreatedevent"),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WhenFailureAndThrowOnFailureTrue_ThrowsInvalidOperationExceptionWithExactMessage()
    {
        var error = Error.Failure("Transport.Failed", "Broker unavailable");
        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Result.Failure(error)));

        var options = new MessagingEventsOptions { ThrowOnFailure = true };
        var sut = new MessagingEventPublisher(_messagePublisher, options);
        var evt = new CustomerCreatedEvent("CUST-1", "test@domain.com");

        Func<Task> act = async () => await sut.PublishAsync(evt);

        var ex = await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        ex.WithMessage($"Failed to publish event '{nameof(CustomerCreatedEvent)}' ({evt.Id}) via messaging publisher. Error: {error}");
    }

    [Fact]
    public async Task PublishAsync_WhenFailureAndThrowOnFailureFalse_DoesNotThrow()
    {
        var error = Error.Failure("Transport.Failed", "Broker unavailable");
        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Result.Failure(error)));

        var options = new MessagingEventsOptions { ThrowOnFailure = false };
        var sut = new MessagingEventPublisher(_messagePublisher, options);
        var evt = new CustomerCreatedEvent("CUST-1", "test@domain.com");

        Func<Task> act = async () => await sut.PublishAsync(evt);

        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task PublishAsync_WithOnPublishFailedCallback_InvokesCallbackOnFailure()
    {
        var error = Error.Failure("Transport.Failed", "Broker unavailable");
        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Result.Failure(error)));

        IEvent? failedEvent = null;
        Error? failedError = null;
        var options = new MessagingEventsOptions
        {
            ThrowOnFailure = false,
            OnPublishFailed = (e, err) =>
            {
                failedEvent = e;
                failedError = err;
            }
        };

        var sut = new MessagingEventPublisher(_messagePublisher, options);
        var evt = new CustomerCreatedEvent("CUST-9", "cb@domain.com");

        await sut.PublishAsync(evt);

        failedEvent.Should().BeSameAs(evt);
        failedError.Should().Be(error);
    }

    [Fact]
    public async Task PublishAsync_WithUseCloudEventsEnvelopeTrue_WrapsInCloudEventAndSetsCeHeaders()
    {
        CloudEvent<VersionedOrderShippedEvent>? capturedCloudEvent = null;
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<VersionedOrderShippedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedCloudEvent = ci.ArgAt<CloudEvent<VersionedOrderShippedEvent>>(0);
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var options = new MessagingEventsOptions
        {
            UseCloudEventsEnvelope = true,
            DefaultSource = "urn:ericksonlopez:shipping",
            SchemaBaseUri = new Uri("https://schemas.ericksonlopez.dev/"),
            DestinationResolver = t => $"topic.{t.Name}"
        };

        var evt = new VersionedOrderShippedEvent("ORD-42");
        var metadata = EventMetadata.Empty with
        {
            CorrelationId = new CorrelationId("corr-42"),
            CausationId = new CausationId("cause-42"),
            TenantId = new TenantId("tenant-42"),
            CustomHeaders = new Dictionary<string, string>
            {
                ["xcustom"] = "val-1",
                ["message-id"] = "should-be-filtered"
            }
        };
        var envelopeId = EventId.New();
        IEventEnvelope<VersionedOrderShippedEvent> customEnv = new CustomEventEnvelope<VersionedOrderShippedEvent>(
            envelopeId,
            new EventType("orders.shipped"),
            new EventVersion(3),
            evt.OccurredAt,
            evt,
            metadata);

        var sut = new MessagingEventPublisher(_messagePublisher, options);
        using (EventContext.SetCurrent(customEnv))
        {
            await sut.PublishAsync(evt);
        }

        capturedCloudEvent.Should().NotBeNull();
        capturedCloudEvent!.SpecVersion.Should().Be("1.0");
        capturedCloudEvent.Type.Should().Be("orders.shipped");
        capturedCloudEvent.Source.ToString().Should().Be("urn:ericksonlopez:shipping");
        capturedCloudEvent.DataSchema.Should().NotBeNull();
        capturedCloudEvent.Data.Should().BeSameAs(evt);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().Be(envelopeId.Value.ToString("N"));
        capturedOptions.Destination.Should().Be("topic.VersionedOrderShippedEvent");
        capturedOptions.CorrelationId.Should().Be("corr-42");
        capturedOptions.CausationId.Should().Be("cause-42");
        capturedOptions.TenantId.Should().Be("tenant-42");
        capturedOptions.SchemaVersion.Should().Be(3);
        capturedOptions.Headers.Should().NotBeNull();
        capturedOptions.Headers!["ce-specversion"].Should().Be("1.0");
        capturedOptions.Headers["ce-id"].Should().Be(capturedCloudEvent.Id);
        capturedOptions.Headers["ce-source"].Should().Be("urn:ericksonlopez:shipping");
        capturedOptions.Headers["ce-type"].Should().Be("orders.shipped");
        capturedOptions.Headers["ce-time"].Should().MatchRegex(@"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+\+00:00$");
        capturedOptions.Headers["ce-datacontenttype"].Should().Be("application/json");
        capturedOptions.Headers["ce-dataschema"].Should().Be(capturedCloudEvent.DataSchema!.ToString());
        capturedOptions.Headers["xcustom"].Should().Be("val-1");
        capturedOptions.Headers.Should().NotContainKey("message-id");
    }

    [Fact]
    public async Task PublishAsync_WithConcreteEventEnvelopeAndWhitespaceDefaultSource_UsesConcreteEnvelopeAndOmitsWhitespaceSource()
    {
        CloudEvent<CustomerCreatedEvent>? capturedCe = null;
        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedCe = ci.ArgAt<CloudEvent<CustomerCreatedEvent>>(0);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var evt = new CustomerCreatedEvent("CUST-WS", "ws@domain.com");
        var concreteEnvelope = new EventEnvelope<CustomerCreatedEvent>(evt, EventMetadata.Empty);
        var sut = new MessagingEventPublisher(_messagePublisher, new MessagingEventsOptions
        {
            UseCloudEventsEnvelope = true,
            DefaultSource = "   "
        });

        using (EventContext.SetCurrent(concreteEnvelope))
        {
            await sut.PublishAsync(evt);
        }

        capturedCe.Should().NotBeNull();
        capturedCe!.Data.Should().BeSameAs(evt);
    }

    [Fact]
    public async Task PublishCloudEventAsync_WithNullDataContentType_OmitsCeDataContentTypeHeader()
    {
        MessagePublishOptions? capturedOptions = null;
        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var evt = new CustomerCreatedEvent("CUST-CT", "ct@domain.com");
        var ce = new CloudEvent<CustomerCreatedEvent>(
            "ce-null-ct",
            new Uri("urn:test:source"),
            "customer.created",
            evt,
            dataContentType: null);

        var sut = new MessagingEventPublisher(_messagePublisher);
        await sut.PublishCloudEventAsync(ce);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.Headers.Should().NotContainKey("ce-datacontenttype");
    }

    [Fact]
    public async Task PublishAsync_WithOuterUnmatchedEnvelopeContextAndSchemaVersion1_InheritsMetadataWithoutSchemaVersionOverride()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var outerEvent = new CustomerCreatedEvent("OUTER", "outer@domain.com");
        var outerMetadata = EventMetadata.Empty with
        {
            CorrelationId = new CorrelationId("corr-outer"),
            CausationId = new CausationId("cause-outer"),
            TenantId = new TenantId("tenant-outer")
        };
        var outerEnvelope = new EventEnvelope<CustomerCreatedEvent>(outerEvent, outerMetadata);

        var innerEvent = new CustomerCreatedEvent("INNER", "inner@domain.com");
        var sut = new MessagingEventPublisher(_messagePublisher);

        using (EventContext.SetCurrent(outerEnvelope))
        {
            await sut.PublishAsync(innerEvent);
        }

        capturedOptions.Should().NotBeNull();
        capturedOptions!.CorrelationId.Should().Be("corr-outer");
        capturedOptions.CausationId.Should().Be("cause-outer");
        capturedOptions.TenantId.Should().Be("tenant-outer");
        capturedOptions.SchemaVersion.Should().BeNull();
        capturedOptions.Headers.Should().BeNull();
    }

    [Fact]
    public async Task PublishAsync_WithUseCloudEventsEnvelopeTrueAndEmptyEventIdAndFailure_ThrowsOnceAndClearsMessageId()
    {
        CloudEvent<CustomerCreatedEvent>? capturedCe = null;
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedCe = ci.ArgAt<CloudEvent<CustomerCreatedEvent>>(0);
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Failure(Error.Failure("CE.Fail", "Down")));
            });

        var evt = new CustomerCreatedEvent("CUST-CE-FAIL", "fail@domain.com") { Id = EventId.Empty };
        var sut = new MessagingEventPublisher(_messagePublisher, new MessagingEventsOptions
        {
            UseCloudEventsEnvelope = true,
            ThrowOnFailure = true
        });

        Func<Task> act = async () => await sut.PublishAsync(evt);
        await act.Should().ThrowExactlyAsync<InvalidOperationException>();

        capturedCe.Should().NotBeNull();
        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().BeNull();
        capturedOptions.SchemaVersion.Should().BeNull();
        await _messagePublisher.Received(1).PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>());
        await _messagePublisher.DidNotReceive().PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishAsync_WithPropagateCloudEventsHeadersTrueAndCustomEnvelope_PublishesRawEventWithCeHeaders()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var options = new MessagingEventsOptions
        {
            UseCloudEventsEnvelope = false,
            PropagateCloudEventsHeaders = true
        };

        var sut = new MessagingEventPublisher(_messagePublisher, options);
        var evt = new CustomerCreatedEvent("CUST-7", "ce@domain.com");
        var customEnv = new CustomEventEnvelope<CustomerCreatedEvent>(
            evt.Id,
            new EventType("customer.created"),
            new EventVersion(1),
            evt.OccurredAt,
            evt,
            EventMetadata.Empty);

        using (EventContext.SetCurrent(customEnv))
        {
            await sut.PublishAsync(evt);
        }

        capturedOptions.Should().NotBeNull();
        capturedOptions!.Headers.Should().NotBeNull();
        capturedOptions.Headers!["ce-specversion"].Should().Be("1.0");
        capturedOptions.Headers.Should().ContainKey("ce-id");
        capturedOptions.Headers.Should().ContainKey("ce-source");
        capturedOptions.Headers.Should().ContainKey("ce-type");
    }

    [Fact]
    public async Task PublishCloudEventAsync_WithGuidAndEmptyGuidAndThrowOnFailureTrue_NormalizesIdsAndUsesParsedEventIdInError()
    {
        MessagePublishOptions? capturedOptions = null;
        var guid = Guid.NewGuid();
        var evt = new CustomerCreatedEvent("CUST-ERR", "err@domain.com");
        var ceWithGuid = new CloudEvent<CustomerCreatedEvent>(
            guid.ToString("D"),
            new Uri("urn:test:source"),
            "customer.created",
            evt);

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Failure(Error.Failure("Err", "Fail")));
            });

        var sut = new MessagingEventPublisher(_messagePublisher, new MessagingEventsOptions { ThrowOnFailure = true });
        Func<Task> act = async () => await sut.PublishCloudEventAsync(ceWithGuid);

        var ex = await act.Should().ThrowExactlyAsync<InvalidOperationException>();
        ex.WithMessage($"*{new EventId(guid)}*");
        capturedOptions!.MessageId.Should().Be(guid.ToString("N"));

        var ceEmptyGuid = new CloudEvent<CustomerCreatedEvent>(
            Guid.Empty.ToString("D"),
            new Uri("urn:test:source"),
            "customer.created",
            evt);
        var sutNoThrow = new MessagingEventPublisher(_messagePublisher, new MessagingEventsOptions { ThrowOnFailure = false });
        await sutNoThrow.PublishCloudEventAsync(ceEmptyGuid);
        capturedOptions.MessageId.Should().BeNull();
    }

    [Fact]
    public async Task PublishAsync_WithAmbientMetadataCustomHeadersOnly_CopiesNonReservedHeaders()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var sut = new MessagingEventPublisher(_messagePublisher);
        var evt = new CustomerCreatedEvent("CUST-8", "hdr@domain.com") { Id = EventId.Empty };
        var metadata = EventMetadata.Empty with
        {
            CorrelationId = new CorrelationId("corr-hdr"),
            CustomHeaders = new Dictionary<string, string>
            {
                ["x-region"] = "us-east",
                ["correlation-id"] = "should-not-override"
            }
        };

        var envelope = new EventEnvelope<CustomerCreatedEvent>(evt, metadata);
        using (EventContext.SetCurrent(envelope))
        {
            await sut.PublishAsync(evt);
        }

        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().BeNull();
        capturedOptions.CorrelationId.Should().Be("corr-hdr");
        capturedOptions.Headers.Should().ContainKey("x-region").WhoseValue.Should().Be("us-east");
        capturedOptions.Headers.Should().NotContainKey("correlation-id");
    }

    [Fact]
    public async Task PublishEnvelopeAsync_WhenEnvelopeNull_ThrowsArgumentNullException()
    {
        var sut = new MessagingEventPublisher(_messagePublisher);
        Func<Task> act = async () => await sut.PublishEnvelopeAsync<CustomerCreatedEvent>(null!);
        await act.Should().ThrowExactlyAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task PublishEnvelopeAsync_WithExplicitEnvelope_SetsAmbientContextAndPublishes()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CustomerCreatedEvent>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var evt = new CustomerCreatedEvent("CUST-ENV", "env@domain.com");
        var metadata = EventMetadata.Empty with
        {
            CorrelationId = new CorrelationId("corr-env"),
            TenantId = new TenantId("tenant-env")
        };
        var envelope = new EventEnvelope<CustomerCreatedEvent>(evt, metadata);
        var sut = new MessagingEventPublisher(_messagePublisher);

        await sut.PublishEnvelopeAsync(envelope);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.CorrelationId.Should().Be("corr-env");
        capturedOptions.TenantId.Should().Be("tenant-env");
        EventContext.Current.Should().BeNull();
    }

    [Fact]
    public async Task PublishCloudEventAsync_WhenCloudEventNull_ThrowsArgumentNullException()
    {
        var sut = new MessagingEventPublisher(_messagePublisher);
        Func<Task> act = async () => await sut.PublishCloudEventAsync<CustomerCreatedEvent>(null!);
        await act.Should().ThrowExactlyAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task PublishCloudEventAsync_WithNonGuidCloudEventId_PublishesUsingRawIdAndHandlesFailure()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Failure(Error.Failure("Pub.Fail", "Down")));
            });

        var evt = new CustomerCreatedEvent("CUST-CE", "ce@domain.com");
        var cloudEvent = new CloudEvent<CustomerCreatedEvent>(
            "custom-ce-id-1",
            new Uri("urn:test:source"),
            "customer.created",
            evt);

        var options = new MessagingEventsOptions { ThrowOnFailure = false };
        var sut = new MessagingEventPublisher(_messagePublisher, options);

        await sut.PublishCloudEventAsync(cloudEvent);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().Be("custom-ce-id-1");
        capturedOptions.Headers!["ce-id"].Should().Be("custom-ce-id-1");
    }

    [Fact]
    public async Task PublishCloudEventAsync_WithGuidCloudEventIdAndSuccess_NormalizesMessageIdToFormatN()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        var guid = Guid.NewGuid();
        var evt = new CustomerCreatedEvent("CUST-GUID", "guid@domain.com");
        var cloudEvent = new CloudEvent<CustomerCreatedEvent>(
            guid.ToString("D"),
            new Uri("urn:test:source"),
            "customer.created",
            evt);

        var sut = new MessagingEventPublisher(_messagePublisher);
        await sut.PublishCloudEventAsync(cloudEvent);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.MessageId.Should().Be(guid.ToString("N"));
    }

    [Fact]
    public async Task PublishCloudEventAsync_WithTypedAndJsonElementExtensions_NormalizesAndFiltersReservedHeaders()
    {
        MessagePublishOptions? capturedOptions = null;

        _messagePublisher.PublishAsync(
            Arg.Any<CloudEvent<CustomerCreatedEvent>>(),
            Arg.Any<MessagePublishOptions?>(),
            Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedOptions = ci.ArgAt<MessagePublishOptions?>(1);
                return ValueTask.FromResult(Result.Result.Success());
            });

        using var doc = System.Text.Json.JsonDocument.Parse("""{"str":"abc","num":42,"t":true,"f":false,"n":null}""");
        var extensions = new Dictionary<string, object?>
        {
            ["extbooltrue"] = true,
            ["extboolfalse"] = false,
            ["extint"] = 123,
            ["extnull"] = null,
            ["extobj"] = new Version(1, 2),
            ["extjstr"] = doc.RootElement.GetProperty("str"),
            ["extjnum"] = doc.RootElement.GetProperty("num"),
            ["extjt"] = doc.RootElement.GetProperty("t"),
            ["extjf"] = doc.RootElement.GetProperty("f"),
            ["extjn"] = doc.RootElement.GetProperty("n"),
            ["traceparent"] = "00-reserved-should-be-filtered"
        };

        var evt = new CustomerCreatedEvent("CUST-EXT", "ext@domain.com");
        var cloudEvent = new CloudEvent<CustomerCreatedEvent>(
            "ext-ce-1",
            new Uri("urn:test:source"),
            "customer.created",
            evt)
        {
            Subject = "subject-1",
            ExtensionAttributes = extensions
        };

        var sut = new MessagingEventPublisher(_messagePublisher);
        await sut.PublishCloudEventAsync(cloudEvent);

        capturedOptions.Should().NotBeNull();
        capturedOptions!.Headers!["ce-subject"].Should().Be("subject-1");
        capturedOptions.Headers["extbooltrue"].Should().Be("true");
        capturedOptions.Headers["extboolfalse"].Should().Be("false");
        capturedOptions.Headers["extint"].Should().Be("123");
        capturedOptions.Headers["extobj"].Should().Be("1.2");
        capturedOptions.Headers["extjstr"].Should().Be("abc");
        capturedOptions.Headers["extjnum"].Should().Be("42");
        capturedOptions.Headers["extjt"].Should().Be("true");
        capturedOptions.Headers["extjf"].Should().Be("false");
        capturedOptions.Headers.Should().NotContainKey("extnull");
        capturedOptions.Headers.Should().NotContainKey("extjn");
        capturedOptions.Headers.Should().NotContainKey("traceparent");
    }
}
