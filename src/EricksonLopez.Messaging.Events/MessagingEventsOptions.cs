// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Result;

namespace EricksonLopez.Messaging.Events;

/// <summary>
/// Specifies configuration options for the messaging event publisher bridge.
/// </summary>
public sealed class MessagingEventsOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether an exception is thrown when publishing fails.
    /// </summary>
    /// <value><see langword="true"/> to throw <see cref="InvalidOperationException"/> on publish failure; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool ThrowOnFailure { get; set; } = true;

    /// <summary>
    /// Gets or sets a custom function to resolve destination topic or exchange names for a given event type.
    /// </summary>
    /// <value>A resolver delegate, or <see langword="null"/> to use the default message routing. The default value is <see langword="null"/>.</value>
    public Func<Type, string?>? DestinationResolver { get; set; }

    /// <summary>
    /// Gets or sets an optional diagnostic callback invoked whenever publishing an event fails,
    /// enabling deterministic observability even when <see cref="ThrowOnFailure"/> is <see langword="false"/>.
    /// </summary>
    /// <value>A failure callback delegate, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Action<IEvent, Error>? OnPublishFailed { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="MessagingEventPublisher"/> wraps events into
    /// CNCF CloudEvents v1.0 <see cref="EricksonLopez.Events.CloudEvents.CloudEvent{TData}"/> structured envelopes
    /// when publishing via <see cref="EricksonLopez.Messaging.Contracts.IMessagePublisher"/>.
    /// </summary>
    /// <value><see langword="true"/> to wrap payloads in CloudEvents envelopes; otherwise, <see langword="false"/> for raw event contract publishing. The default value is <see langword="false"/>.</value>
    public bool UseCloudEventsEnvelope { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether CNCF CloudEvents v1.0 binary-mode headers (<c>ce-specversion</c>,
    /// <c>ce-id</c>, <c>ce-source</c>, <c>ce-type</c>, <c>ce-time</c>, <c>ce-datacontenttype</c>) are attached to
    /// <see cref="EricksonLopez.Messaging.Contracts.MessagePublishOptions.Headers"/> even when
    /// <see cref="UseCloudEventsEnvelope"/> is <see langword="false"/>.
    /// </summary>
    /// <value><see langword="true"/> to propagate binary-mode CloudEvents headers; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool PropagateCloudEventsHeaders { get; set; }

    /// <summary>
    /// Gets or sets an optional RFC 3986 URI-reference fallback for the CloudEvents <c>source</c> attribute
    /// when neither ambient <see cref="EricksonLopez.Events.Metadata.EventMetadata.Source"/> nor
    /// <see cref="EricksonLopez.Events.Attributes.EventSourceAttribute"/> is present.
    /// </summary>
    /// <value>A fallback source URI-reference string, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? DefaultSource { get; set; }

    /// <summary>
    /// Gets or sets an optional base URI used to construct the CloudEvents <c>dataschema</c> URI
    /// when wrapping events in CloudEvents v1.0 envelopes.
    /// </summary>
    /// <value>A base <see cref="Uri"/> for event schemas, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Uri? SchemaBaseUri { get; set; }
}
