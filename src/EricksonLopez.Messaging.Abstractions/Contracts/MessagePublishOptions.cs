// Copyright © Erickson Lopez. MIT License.
using System.Collections.Generic;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Specifies configuration options for publishing messages to multiple subscribers.
/// </summary>
public sealed class MessagePublishOptions
{
    /// <summary>
    /// Gets or sets an explicit deterministic message identifier (for Outbox replay or idempotent event bridging).
    /// When <see langword="null"/> or whitespace, a monotonic UUIDv7 identifier is generated automatically.
    /// </summary>
    public string? MessageId { get; set; }

    /// <summary>
    /// Gets or sets the custom destination topic or exchange name.
    /// </summary>
    public string? Destination { get; set; }

    /// <summary>
    /// Gets or sets the correlation identifier for end-to-end distributed tracing.
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Gets or sets the causation identifier of the triggering message or event.
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Gets or sets the tenant identifier for multi-tenant isolation and routing.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Gets or sets the partition key for deterministic message ordering across partitions.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets or sets the payload schema contract version. When <see langword="null"/>, defaults to <c>1</c>.
    /// </summary>
    public int? SchemaVersion { get; set; }

    /// <summary>
    /// Gets or sets custom key-value headers attached to the message envelope.
    /// </summary>
    public IReadOnlyDictionary<string, string>? Headers { get; set; }
}
