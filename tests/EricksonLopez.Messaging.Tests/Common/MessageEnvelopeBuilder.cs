// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;

namespace EricksonLopez.Messaging.Tests.Common;

using EricksonLopez.Messaging.Contracts;

public sealed class MessageEnvelopeBuilder<T> where T : class, IMessage
{
    private T? _payload;
    private string _messageType = "test.event.v1";
    private string? _correlationId = "corr-test-builder";
    private string? _causationId;
    private string? _traceParent;
    private string? _tenantId;
    private string? _partitionKey;
    private string _contentType = "application/json";
    private int _schemaVersion = 1;
    private readonly Dictionary<string, string> _headers = new();

    public MessageEnvelopeBuilder<T> WithPayload(T payload)
    {
        _payload = payload ?? throw new ArgumentNullException(nameof(payload));
        return this;
    }

    public MessageEnvelopeBuilder<T> WithMessageType(string messageType)
    {
        _messageType = messageType ?? throw new ArgumentNullException(nameof(messageType));
        return this;
    }

    public MessageEnvelopeBuilder<T> WithCorrelationId(string? correlationId)
    {
        _correlationId = correlationId;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithCausationId(string? causationId)
    {
        _causationId = causationId;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithTraceParent(string? traceParent)
    {
        _traceParent = traceParent;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithTenantId(string? tenantId)
    {
        _tenantId = tenantId;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithPartitionKey(string? partitionKey)
    {
        _partitionKey = partitionKey;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithContentType(string contentType)
    {
        _contentType = contentType ?? throw new ArgumentNullException(nameof(contentType));
        return this;
    }

    public MessageEnvelopeBuilder<T> WithSchemaVersion(int schemaVersion)
    {
        _schemaVersion = schemaVersion;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithHeader(string key, string value)
    {
        _headers[key] = value;
        return this;
    }

    public MessageEnvelopeBuilder<T> WithHeaders(IDictionary<string, string> headers)
    {
        if (headers != null)
        {
            foreach (var kvp in headers)
            {
                _headers[kvp.Key] = kvp.Value;
            }
        }
        return this;
    }

    public MessageEnvelope<T> Build()
    {
        if (_payload == null)
        {
            throw new InvalidOperationException("Payload must be specified before building MessageEnvelope.");
        }

        var metadata = new TransportMessageMetadata(
            MessageId: Guid.NewGuid().ToString("N"),
            MessageType: _messageType,
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: _correlationId ?? Guid.NewGuid().ToString("N"),
            CausationId: _causationId,
            TraceParent: _traceParent,
            TenantId: _tenantId,
            PartitionKey: _partitionKey,
            ContentType: _contentType,
            SchemaVersion: _schemaVersion,
            Headers: _headers.Count > 0 ? new Dictionary<string, string>(_headers) : null);

        return new MessageEnvelope<T>(_payload, metadata);
    }
}



