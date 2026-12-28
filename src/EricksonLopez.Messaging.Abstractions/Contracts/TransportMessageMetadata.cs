// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Represents metadata associated with a message for distributed routing, tracing, and transport concerns.
/// </summary>
/// <param name="MessageId">The unique identifier of the message.</param>
/// <param name="MessageType">The stable string type identifier representing the payload schema.</param>
/// <param name="Timestamp">The UTC timestamp indicating when the message was generated.</param>
/// <param name="CorrelationId">The correlation identifier for end-to-end distributed tracing.</param>
/// <param name="CausationId">The causation identifier indicating the originating event or command, if available.</param>
/// <param name="TraceParent">The W3C traceparent string for distributed OpenTelemetry propagation, if available.</param>
/// <param name="TenantId">The tenant identifier for multi-tenant isolation and routing, if available.</param>
/// <param name="PartitionKey">The partition key for deterministic sharded ordering, if available.</param>
/// <param name="ContentType">The MIME content type of the serialized payload.</param>
/// <param name="SchemaVersion">The integer version of the payload schema contract.</param>
/// <param name="Headers">The custom key-value headers for transport extensions, if available.</param>
public record TransportMessageMetadata(
    string MessageId,
    string MessageType,
    DateTimeOffset Timestamp,
    string CorrelationId,
    string? CausationId = null,
    string? TraceParent = null,
    string? TenantId = null,
    string? PartitionKey = null,
    string ContentType = "application/json",
    int SchemaVersion = 1,
    IReadOnlyDictionary<string, string>? Headers = null)
{
    private static readonly Func<string> DefaultMessageIdGenerator = static () =>
        string.Create(32, Guid.CreateVersion7(), static (span, guid) => guid.TryFormat(span, out _, "N"));

    private static Func<string> CurrentMessageIdGenerator = DefaultMessageIdGenerator;

    /// <summary>
    /// Gets or sets the thread-safe generator function used to produce unique 32-character message identifiers.
    /// Defaults to monotonic UUIDv7 formatted as a 32-character hexadecimal string without hyphens.
    /// </summary>
    /// <exception cref="ArgumentNullException"><paramref name="value"/> is <see langword="null"/>.</exception>
    public static Func<string> MessageIdGenerator
    {
        get => Volatile.Read(ref CurrentMessageIdGenerator);
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            Volatile.Write(ref CurrentMessageIdGenerator, value);
        }
    }

    /// <summary>
    /// Creates a new <see cref="TransportMessageMetadata"/> instance with a generated message identifier, current UTC timestamp, and the specified optional fields.
    /// </summary>
    /// <param name="messageType">The stable string identifier for the message schema contract (e.g., <c>orders.order-created.v1</c>).</param>
    /// <param name="correlationId">The correlation identifier for distributed tracing. When <see langword="null"/>, defaults to the generated <see cref="MessageId"/>.</param>
    /// <param name="causationId">The causation identifier of the triggering message, if available.</param>
    /// <param name="traceParent">The W3C traceparent header value for OpenTelemetry propagation, if available.</param>
    /// <param name="tenantId">The identifier of the tenant context, if applicable.</param>
    /// <param name="partitionKey">The partition key for sharded message ordering, if applicable.</param>
    /// <param name="schemaVersion">The integer version of the payload schema contract. Defaults to <c>1</c>.</param>
    /// <param name="headers">The custom key-value transport extension headers, if any. Reserved envelope header names are stripped and the dictionary is defensively snapshotted.</param>
    /// <returns>
    /// A new <see cref="TransportMessageMetadata"/> instance with a generated <see cref="MessageId"/>, the current UTC timestamp as <see cref="Timestamp"/>,
    /// and a resolved <see cref="CorrelationId"/> (defaulting to <see cref="MessageId"/> when <paramref name="correlationId"/> is <see langword="null"/>).
    /// </returns>
    /// <exception cref="ArgumentException"><paramref name="messageType"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="schemaVersion"/> is less than or equal to zero.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S107:Methods should not have too many parameters", Justification = "Factory method maps directly to all message envelope metadata contract fields.")]
    public static TransportMessageMetadata Create(
        string messageType,
        string? correlationId = null,
        string? causationId = null,
        string? traceParent = null,
        string? tenantId = null,
        string? partitionKey = null,
        int schemaVersion = 1,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        return Create(
            messageType: messageType,
            correlationId: correlationId,
            causationId: causationId,
            traceParent: traceParent,
            tenantId: tenantId,
            partitionKey: partitionKey,
            schemaVersion: schemaVersion,
            headers: headers,
            messageId: null);
    }

    /// <summary>
    /// Creates a new <see cref="TransportMessageMetadata"/> instance using an explicit or generated message identifier, current UTC timestamp, and defensively snapshotted headers.
    /// </summary>
    /// <param name="messageType">The stable string identifier for the message schema contract (e.g., <c>orders.order-created.v1</c>).</param>
    /// <param name="correlationId">The correlation identifier for distributed tracing. When <see langword="null"/>, defaults to the resolved <see cref="MessageId"/>.</param>
    /// <param name="causationId">The causation identifier of the triggering message, if available.</param>
    /// <param name="traceParent">The W3C traceparent header value for OpenTelemetry propagation, if available.</param>
    /// <param name="tenantId">The identifier of the tenant context, if applicable.</param>
    /// <param name="partitionKey">The partition key for sharded message ordering, if applicable.</param>
    /// <param name="schemaVersion">The integer version of the payload schema contract.</param>
    /// <param name="headers">The custom key-value transport extension headers, if any. Reserved envelope header names are stripped and the dictionary is defensively snapshotted.</param>
    /// <param name="messageId">An explicit deterministic message identifier (for Outbox replay or event bridging); when <see langword="null"/> or whitespace, <see cref="MessageIdGenerator"/> is invoked.</param>
    /// <returns>A new <see cref="TransportMessageMetadata"/> instance.</returns>
    /// <exception cref="ArgumentException"><paramref name="messageType"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="schemaVersion"/> is less than or equal to zero.</exception>
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S107:Methods should not have too many parameters", Justification = "Factory method maps directly to all message envelope metadata contract fields.")]
    public static TransportMessageMetadata Create(
        string messageType,
        string? correlationId,
        string? causationId,
        string? traceParent,
        string? tenantId,
        string? partitionKey,
        int schemaVersion,
        IReadOnlyDictionary<string, string>? headers,
        string? messageId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(schemaVersion, 0);

        string resolvedMessageId;
        if (!string.IsNullOrWhiteSpace(messageId))
        {
            resolvedMessageId = messageId;
        }
        else
        {
            var generated = MessageIdGenerator();
            resolvedMessageId = !string.IsNullOrWhiteSpace(generated) ? generated : DefaultMessageIdGenerator();
        }

        var resolvedCorrelationId = correlationId ?? resolvedMessageId;
        var sanitizedHeaders = ReservedMessageHeaders.SanitizeAndSnapshot(headers);

        return new TransportMessageMetadata(
            MessageId: resolvedMessageId,
            MessageType: messageType,
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: resolvedCorrelationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            ContentType: "application/json",
            SchemaVersion: schemaVersion,
            Headers: sanitizedHeaders);
    }
}
