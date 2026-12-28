// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Context;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Events.Registry;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Events;

/// <summary>
/// Dispatches domain and integration events through an <see cref="IMessagePublisher"/>,
/// supporting ambient <see cref="EventContext"/> propagation and CNCF CloudEvents v1.0 envelope wrapping.
/// </summary>
public sealed class MessagingEventPublisher : IEventPublisher
{
    private static readonly Meter EventsBridgeMeter = new("EricksonLopez.Messaging", "3.0.0");
    private static readonly Counter<long> EventsPublishFailedCounter = EventsBridgeMeter.CreateCounter<long>(
        "messaging.events.publish_failed",
        unit: "{event}",
        description: "Number of domain or integration events that failed to publish via the messaging bridge.");

    private readonly IMessagePublisher _messagePublisher;
    private readonly MessagingEventsOptions _options;
    private readonly ILogger<MessagingEventPublisher>? _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingEventPublisher"/> class with the specified message publisher, options, and logger.
    /// </summary>
    /// <param name="messagePublisher">The message publisher implementation.</param>
    /// <param name="options">The publisher configuration options, if specified.</param>
    /// <param name="logger">The optional diagnostic logger.</param>
    /// <exception cref="ArgumentNullException"><paramref name="messagePublisher"/> is <see langword="null"/>.</exception>
    public MessagingEventPublisher(
        IMessagePublisher messagePublisher,
        MessagingEventsOptions? options = null,
        ILogger<MessagingEventPublisher>? logger = null)
    {
        _messagePublisher = messagePublisher ?? throw new ArgumentNullException(nameof(messagePublisher));
        _options = options ?? new MessagingEventsOptions();
        _logger = logger;
    }

    /// <inheritdoc/>
    /// <exception cref="ArgumentNullException"><paramref name="eventInstance"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">
    /// Publishing via the underlying message transport failed and <see cref="MessagingEventsOptions.ThrowOnFailure"/> is <see langword="true"/>.
    /// </exception>
    public async ValueTask PublishAsync<TEvent>(
        TEvent eventInstance,
        CancellationToken cancellationToken = default) where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(eventInstance);

        var activeEnvelope = EventContext.Current;
        var matchedEnvelope = activeEnvelope is IEventEnvelope<TEvent> typedEnv && ReferenceEquals(typedEnv.Payload, eventInstance)
            ? typedEnv
            : null;
        var ambientMetadata = matchedEnvelope?.Metadata ?? activeEnvelope?.Metadata;
        var descriptor = StaticEventTypeRegistry.GetDescriptor<TEvent>();

        var eventId = matchedEnvelope is not null && !matchedEnvelope.Id.IsEmpty
            ? matchedEnvelope.Id
            : eventInstance.Id;

        var schemaVersion = matchedEnvelope?.Version ?? descriptor.Version;

        if (_options.UseCloudEventsEnvelope)
        {
            var envelope = BuildEventEnvelope(eventInstance, matchedEnvelope, ambientMetadata);
            var cloudEvent = BuildCloudEvent(envelope);
            var ceOptions = BuildPublishOptionsForCloudEvent(
                cloudEvent,
                typeof(TEvent),
                explicitMessageId: eventId.Value != Guid.Empty ? eventId.Value.ToString("N") : null,
                schemaVersion: schemaVersion.Value > 1 ? (int)schemaVersion.Value : null);

            var ceResult = await _messagePublisher.PublishAsync(
                cloudEvent,
                ceOptions,
                cancellationToken).ConfigureAwait(false);

            HandlePublishOutcome(eventInstance, typeof(TEvent).Name, eventId, ceResult);
            return;
        }

        Dictionary<string, string>? headers = null;
        if (_options.PropagateCloudEventsHeaders)
        {
            var envelope = BuildEventEnvelope(eventInstance, matchedEnvelope, ambientMetadata);
            var cloudEvent = BuildCloudEvent(envelope);
            headers = BuildCloudEventsHeaders(cloudEvent);
        }
        else if (ambientMetadata is { CustomHeaders.Count: > 0 })
        {
            headers = CopyCustomHeaders(ambientMetadata.CustomHeaders);
        }

        var eventGuid = eventId.Value;
        var publishOptions = new MessagePublishOptions
        {
            MessageId = eventGuid != Guid.Empty ? eventGuid.ToString("N") : null,
            Destination = _options.DestinationResolver?.Invoke(typeof(TEvent)),
            CorrelationId = ambientMetadata is { CorrelationId.IsEmpty: false } ? ambientMetadata.CorrelationId.Value : null,
            CausationId = ambientMetadata is { CausationId.IsEmpty: false } ? ambientMetadata.CausationId.Value : null,
            TenantId = ambientMetadata is { TenantId.IsEmpty: false } ? ambientMetadata.TenantId.Value : null,
            SchemaVersion = schemaVersion.Value > 1 ? (int)schemaVersion.Value : null,
            Headers = headers
        };

        var result = await _messagePublisher.PublishAsync(
            eventInstance,
            publishOptions,
            cancellationToken).ConfigureAwait(false);

        HandlePublishOutcome(eventInstance, typeof(TEvent).Name, eventId, result);
    }

    /// <summary>
    /// Publishes an event wrapped in an <see cref="IEventEnvelope{TEvent}"/> carrying ambient metadata through <see cref="IMessagePublisher"/>.
    /// </summary>
    /// <typeparam name="TEvent">The concrete event type to publish.</typeparam>
    /// <param name="envelope">The event envelope carrying payload and metadata.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) publish operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/> is <see langword="null"/>.</exception>
    public async ValueTask PublishEnvelopeAsync<TEvent>(
        IEventEnvelope<TEvent> envelope,
        CancellationToken cancellationToken = default) where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(envelope);

        using (EventContext.SetCurrent(envelope))
        {
            await PublishAsync(envelope.Payload, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Publishes a pre-constructed CNCF CloudEvents v1.0 <see cref="CloudEvent{TEvent}"/> envelope through <see cref="IMessagePublisher"/>.
    /// </summary>
    /// <typeparam name="TEvent">The concrete event payload type.</typeparam>
    /// <param name="cloudEvent">The CloudEvents v1.0 envelope to publish.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) publish operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="cloudEvent"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">
    /// Publishing via the underlying message transport failed and <see cref="MessagingEventsOptions.ThrowOnFailure"/> is <see langword="true"/>.
    /// </exception>
    public async ValueTask PublishCloudEventAsync<TEvent>(
        CloudEvent<TEvent> cloudEvent,
        CancellationToken cancellationToken = default) where TEvent : IEvent
    {
        ArgumentNullException.ThrowIfNull(cloudEvent);

        string? messageId = EricksonLopez.Events.Identifiers.EventId.TryParse(cloudEvent.Id, null, out var parsedEventId)
            ? (parsedEventId.Value != Guid.Empty ? parsedEventId.Value.ToString("N") : null)
            : cloudEvent.Id;

        var publishOptions = BuildPublishOptionsForCloudEvent(
            cloudEvent,
            typeof(TEvent),
            explicitMessageId: messageId,
            schemaVersion: null);

        var result = await _messagePublisher.PublishAsync(
            cloudEvent,
            publishOptions,
            cancellationToken).ConfigureAwait(false);

        HandlePublishOutcome(cloudEvent.Data, typeof(TEvent).Name, parsedEventId.IsEmpty ? cloudEvent.Data.Id : parsedEventId, result);
    }

    private static EventEnvelope<TEvent> BuildEventEnvelope<TEvent>(
        TEvent eventInstance,
        IEventEnvelope<TEvent>? matchedEnvelope,
        EventMetadata? ambientMetadata) where TEvent : IEvent
    {
        if (matchedEnvelope is EventEnvelope<TEvent> concrete)
        {
            return concrete;
        }

        return matchedEnvelope is not null
            ? new EventEnvelope<TEvent>(
                matchedEnvelope.Id,
                matchedEnvelope.Type,
                matchedEnvelope.Version,
                matchedEnvelope.OccurredAt,
                eventInstance,
                matchedEnvelope.Metadata)
            : new EventEnvelope<TEvent>(eventInstance, ambientMetadata);
    }

    private CloudEvent<TEvent> BuildCloudEvent<TEvent>(EventEnvelope<TEvent> envelope) where TEvent : IEvent
    {
        return !string.IsNullOrWhiteSpace(_options.DefaultSource)
            ? envelope.ToCloudEvent(_options.DefaultSource, _options.SchemaBaseUri)
            : envelope.ToCloudEvent(defaultSource: (Uri?)null, schemaBaseUri: _options.SchemaBaseUri);
    }

    private MessagePublishOptions BuildPublishOptionsForCloudEvent<TEvent>(
        CloudEvent<TEvent> cloudEvent,
        Type eventClrType,
        string? explicitMessageId,
        int? schemaVersion) where TEvent : IEvent
    {
        return new MessagePublishOptions
        {
            MessageId = explicitMessageId,
            Destination = _options.DestinationResolver?.Invoke(eventClrType),
            CorrelationId = cloudEvent.CorrelationId,
            CausationId = cloudEvent.CausationId,
            TenantId = cloudEvent.TenantId,
            SchemaVersion = schemaVersion,
            Headers = BuildCloudEventsHeaders(cloudEvent)
        };
    }

    private static Dictionary<string, string> BuildCloudEventsHeaders<TEvent>(CloudEvent<TEvent> cloudEvent) where TEvent : IEvent
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["ce-specversion"] = cloudEvent.SpecVersion,
            ["ce-id"] = cloudEvent.Id,
            ["ce-source"] = cloudEvent.Source.ToString(),
            ["ce-type"] = cloudEvent.Type
        };

        if (cloudEvent.Time.HasValue)
        {
            headers["ce-time"] = cloudEvent.Time.Value.ToUniversalTime().ToString("O", CultureInfo.InvariantCulture);
        }

        if (!string.IsNullOrWhiteSpace(cloudEvent.DataContentType))
        {
            headers["ce-datacontenttype"] = cloudEvent.DataContentType;
        }

        if (!string.IsNullOrWhiteSpace(cloudEvent.Subject))
        {
            headers["ce-subject"] = cloudEvent.Subject;
        }

        if (cloudEvent.DataSchema is not null)
        {
            headers["ce-dataschema"] = cloudEvent.DataSchema.ToString();
        }

        if (cloudEvent.ExtensionAttributes is not null)
        {
            foreach (var pair in cloudEvent.ExtensionAttributes)
            {
                var normalized = FormatExtensionAttributeValue(pair.Value);
                if (normalized is not null && !ReservedMessageHeaders.IsReserved(pair.Key))
                {
                    headers[pair.Key] = normalized;
                }
            }
        }

        return headers;
    }

    private static string? FormatExtensionAttributeValue(object? value) =>
        value switch
        {
            null => null,
            bool b => b ? "true" : "false",
            JsonElement je => je.ValueKind switch
            {
                JsonValueKind.Null or JsonValueKind.Undefined => null,
                JsonValueKind.True => "true",
                JsonValueKind.False => "false",
                JsonValueKind.String => je.GetString(),
                _ => je.GetRawText()
            },
            IFormattable formattable => formattable.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString()
        };

    private static Dictionary<string, string> CopyCustomHeaders(IReadOnlyDictionary<string, string> customHeaders)
    {
        var copy = new Dictionary<string, string>(customHeaders.Count, StringComparer.Ordinal);
        foreach (var pair in customHeaders)
        {
            if (!ReservedMessageHeaders.IsReserved(pair.Key))
            {
                copy[pair.Key] = pair.Value;
            }
        }

        return copy;
    }

    private void HandlePublishOutcome(
        IEvent eventInstance,
        string eventTypeName,
        EricksonLopez.Events.Identifiers.EventId eventId,
        EricksonLopez.Result.Result result)
    {
        if (result.IsSuccess)
        {
            return;
        }

        EventsPublishFailedCounter.Add(
            1,
            new KeyValuePair<string, object?>("messaging.event.type", eventTypeName),
            new KeyValuePair<string, object?>("error.type", result.Error.Code));

        Activity.Current?.SetStatus(ActivityStatusCode.Error, result.Error.Code);

        if (_logger is not null)
        {
            MessagingEventsLog.PublishFailed(
                _logger,
                eventTypeName,
                eventId,
                result.Error.Code,
                result.Error.Description);
        }

        _options.OnPublishFailed?.Invoke(eventInstance, result.Error);

        if (_options.ThrowOnFailure)
        {
            throw new InvalidOperationException(
                $"Failed to publish event '{eventTypeName}' ({eventId}) via messaging publisher. Error: {result.Error}");
        }
    }
}
