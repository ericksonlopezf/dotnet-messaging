// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Transport.AzureServiceBus;

using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using global::Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides an Azure Service Bus message transport driver supporting batching, deferral, readiness checks, and subscription management.
/// </summary>
public sealed class AzureServiceBusMessageTransport : IDeferableMessageTransport, IBatchMessageTransport, ITransportReadinessCheck, IAsyncDisposable, IDisposable
{
    private const string TopicSubscriptionsSegment = "/Subscriptions/";

    private readonly AzureServiceBusTransportOptions _options;
    private readonly ILogger<AzureServiceBusMessageTransport> _logger;
    private readonly ServiceBusClient _client;
    private readonly ConcurrentDictionary<string, ServiceBusSender> _senders = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, ServiceBusProcessor> _processors = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="AzureServiceBusMessageTransport"/> class with the specified options, client, and logger.
    /// </summary>
    /// <param name="options">The Azure Service Bus transport configuration options, if specified.</param>
    /// <param name="client">The explicit Azure Service Bus client instance, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    /// <exception cref="InvalidOperationException">Neither connection string, fully qualified namespace, nor client was configured.</exception>
    public AzureServiceBusMessageTransport(
        IOptions<AzureServiceBusTransportOptions>? options = null,
        ServiceBusClient? client = null,
        ILogger<AzureServiceBusMessageTransport>? logger = null)
    {
        _options = options?.Value ?? new AzureServiceBusTransportOptions();
        _logger = logger ?? NullLogger<AzureServiceBusMessageTransport>.Instance;

        if (client is not null)
        {
            _client = client;
        }
        else if (!string.IsNullOrWhiteSpace(_options.ConnectionString))
        {
            _client = new ServiceBusClient(_options.ConnectionString);
        }
        else if (!string.IsNullOrWhiteSpace(_options.FullyQualifiedNamespace))
        {
            var credential = _options.Credential ?? new global::Azure.Identity.DefaultAzureCredential();
            _client = new ServiceBusClient(_options.FullyQualifiedNamespace, credential);
        }
        else
        {
            throw new InvalidOperationException("AzureServiceBus connection string, fully-qualified namespace, or explicit client must be provided.");
        }
    }

    /// <inheritdoc />
    public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_disposed || _client.IsClosed)
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("Azure Service Bus client is closed or disposed."));
        }

        return ValueTask.FromResult(HealthCheckResult.Healthy("Azure Service Bus client is active and ready."));
    }

    private ServiceBusSender GetOrCreateSender(string destination)
    {
        var senderEntity = TrySplitTopicSubscription(destination, out var topicName, out _)
            ? topicName
            : destination;

        return _senders.GetOrAdd(senderEntity, name => _client.CreateSender(name));
    }

    private static bool TrySplitTopicSubscription(string destination, out string topicName, out string subscriptionName)
    {
        var idx = destination.IndexOf(TopicSubscriptionsSegment, StringComparison.OrdinalIgnoreCase);
        if (idx > 0)
        {
            var topic = destination[..idx].Trim('/');
            var sub = destination[(idx + TopicSubscriptionsSegment.Length)..].Trim('/');
            if (!string.IsNullOrWhiteSpace(topic) && !string.IsNullOrWhiteSpace(sub))
            {
                topicName = topic;
                subscriptionName = sub;
                return true;
            }
        }

        topicName = string.Empty;
        subscriptionName = string.Empty;
        return false;
    }

    private ServiceBusMessage CreateServiceBusMessage(ReadOnlyMemory<byte> payload, TransportMessageMetadata metadata)
    {
        var sbMessage = new ServiceBusMessage(new BinaryData(payload))
        {
            MessageId = metadata.MessageId,
            Subject = metadata.MessageType,
            CorrelationId = metadata.CorrelationId,
            ContentType = metadata.ContentType ?? "application/json"
        };

        if (!string.IsNullOrWhiteSpace(metadata.TraceParent))
        {
            sbMessage.ApplicationProperties["traceparent"] = metadata.TraceParent;
        }
        if (!string.IsNullOrWhiteSpace(metadata.CausationId))
        {
            sbMessage.ApplicationProperties["causation-id"] = metadata.CausationId;
        }
        if (!string.IsNullOrWhiteSpace(metadata.TenantId))
        {
            sbMessage.ApplicationProperties["tenant-id"] = metadata.TenantId;
        }
        if (!string.IsNullOrWhiteSpace(metadata.PartitionKey))
        {
            sbMessage.PartitionKey = metadata.PartitionKey;
            if (_options.UseSessions)
            {
                sbMessage.SessionId = metadata.PartitionKey;
            }
        }
        if (metadata.SchemaVersion > 1)
        {
            sbMessage.ApplicationProperties["schema-version"] = metadata.SchemaVersion.ToString(CultureInfo.InvariantCulture);
        }

        if (metadata.Headers is not null)
        {
            foreach (var pair in metadata.Headers)
            {
                if (!ReservedMessageHeaders.IsReserved(pair.Key))
                {
                    sbMessage.ApplicationProperties[pair.Key] = pair.Value;
                }
            }
        }

        return sbMessage;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<Result> PublishRawAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        try
        {
            var sender = GetOrCreateSender(destination);
            var sbMessage = CreateServiceBusMessage(payload, metadata);

            await sender.SendMessageAsync(sbMessage, cancellationToken).ConfigureAwait(false);
            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AzureServiceBusLog.PublishFailed(_logger, ex, destination);
            return Result.Failure(Error.Failure(
                code: "AzureServiceBus.PublishFailed",
                description: $"Failed to publish message to '{destination}': {sanitized}"));
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<Result> PublishBatchRawAsync(
        string destination,
        IReadOnlyList<(ReadOnlyMemory<byte> Payload, TransportMessageMetadata Metadata)> batch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(batch);

        if (batch.Count == 0)
        {
            return Result.Success();
        }

        try
        {
            var sender = GetOrCreateSender(destination);
            var sbMessages = new List<ServiceBusMessage>(batch.Count);
            foreach (var (payload, metadata) in batch)
            {
                sbMessages.Add(CreateServiceBusMessage(payload, metadata));
            }

            var currentBatch = await sender.CreateMessageBatchAsync(cancellationToken).ConfigureAwait(false);
            if (currentBatch is null)
            {
                // Unconfigured test double fallback where CreateMessageBatchAsync returns null
                await sender.SendMessagesAsync(sbMessages, cancellationToken).ConfigureAwait(false);
                return Result.Success();
            }

            try
            {
                foreach (var sbMessage in sbMessages)
                {
                    if (!currentBatch.TryAddMessage(sbMessage))
                    {
                        if (currentBatch.Count == 0)
                        {
                            return Result.Failure(Error.Failure(
                                code: "AzureServiceBus.MessageTooLarge",
                                description: $"A single message targeting '{destination}' exceeds the maximum AMQP frame batch size ({currentBatch.MaxSizeInBytes} bytes)."));
                        }

                        await sender.SendMessagesAsync(currentBatch, cancellationToken).ConfigureAwait(false);
                        currentBatch.Dispose();
                        currentBatch = await sender.CreateMessageBatchAsync(cancellationToken).ConfigureAwait(false);

                        if (!currentBatch.TryAddMessage(sbMessage))
                        {
                            return Result.Failure(Error.Failure(
                                code: "AzureServiceBus.MessageTooLarge",
                                description: $"A single message targeting '{destination}' exceeds the maximum AMQP frame batch size ({currentBatch.MaxSizeInBytes} bytes)."));
                        }
                    }
                }

                if (currentBatch.Count > 0)
                {
                    await sender.SendMessagesAsync(currentBatch, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                currentBatch?.Dispose();
            }

            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AzureServiceBusLog.BatchPublishFailed(_logger, ex, batch.Count, destination);
            return Result.Failure(Error.Failure(
                code: "AzureServiceBus.BatchPublishFailed",
                description: $"Failed to publish batch to '{destination}': {sanitized}"));
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<Result> DeferRawAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        TimeSpan delay,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        try
        {
            var sender = GetOrCreateSender(destination);
            var sbMessage = CreateServiceBusMessage(payload, metadata);
            var effectiveDelay = delay > TimeSpan.Zero ? delay : TimeSpan.Zero;
            sbMessage.ScheduledEnqueueTime = DateTimeOffset.UtcNow.Add(effectiveDelay);

            await sender.SendMessageAsync(sbMessage, cancellationToken).ConfigureAwait(false);
            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AzureServiceBusLog.DeferFailed(_logger, ex, destination);
            return Result.Failure(Error.Failure(
                code: "AzureServiceBus.DeferFailed",
                description: $"Failed to defer message to '{destination}': {sanitized}"));
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="messageHandler"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<Result> SubscribeAsync(
        string destination,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        TransportSubscriptionOptions options,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(messageHandler);
        ArgumentNullException.ThrowIfNull(options);

        try
        {
            var processorOptions = new ServiceBusProcessorOptions
            {
                MaxConcurrentCalls = Math.Max(1, options.MaxConcurrency),
                PrefetchCount = Math.Max(0, options.PrefetchCount),
                AutoCompleteMessages = false,
                MaxAutoLockRenewalDuration = _options.MaxAutoLockRenewalDuration
            };

            ServiceBusProcessor processor;
            if (TrySplitTopicSubscription(destination, out var topicName, out var inlineSubName))
            {
                processor = _client.CreateProcessor(topicName, inlineSubName, processorOptions);
            }
            else if (!string.IsNullOrWhiteSpace(_options.SubscriptionName))
            {
                processor = _client.CreateProcessor(destination, _options.SubscriptionName, processorOptions);
            }
            else
            {
                processor = _client.CreateProcessor(destination, processorOptions);
            }

            processor.ProcessMessageAsync += async args =>
            {
                var headers = new Dictionary<string, string>(StringComparer.Ordinal);
                if (args.Message.ApplicationProperties is not null)
                {
                    foreach (var pair in args.Message.ApplicationProperties)
                    {
                        headers[pair.Key] = pair.Value?.ToString() ?? string.Empty;
                    }
                }

                headers.TryGetValue("traceparent", out var traceParent);
                headers.TryGetValue("causation-id", out var causationId);
                headers.TryGetValue("tenant-id", out var tenantId);
                var partitionKey = args.Message.PartitionKey
                    ?? args.Message.SessionId
                    ?? (headers.TryGetValue("partition-key", out var pk) ? pk : null);
                var schemaVersion = headers.TryGetValue("schema-version", out var sVer) &&
                    int.TryParse(sVer, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedVer) &&
                    parsedVer > 0
                    ? parsedVer
                    : 1;

                var meta = new TransportMessageMetadata(
                    MessageId: args.Message.MessageId ?? Guid.NewGuid().ToString("N"),
                    MessageType: args.Message.Subject ?? "application/octet-stream",
                    Timestamp: args.Message.EnqueuedTime,
                    CorrelationId: args.Message.CorrelationId ?? Guid.NewGuid().ToString("N"),
                    CausationId: causationId,
                    TraceParent: traceParent,
                    TenantId: tenantId,
                    PartitionKey: partitionKey,
                    ContentType: args.Message.ContentType ?? "application/json",
                    SchemaVersion: schemaVersion,
                    Headers: headers);

                var ackResult = await messageHandler(args.Message.Body.ToMemory(), meta, args.CancellationToken).ConfigureAwait(false);

                try
                {
                    switch (ackResult)
                    {
                        case TransportAckResult.Ack:
                            await args.CompleteMessageAsync(args.Message, args.CancellationToken).ConfigureAwait(false);
                            break;
                        case TransportAckResult.NackRequeue:
                            await args.AbandonMessageAsync(args.Message, null, args.CancellationToken).ConfigureAwait(false);
                            break;
                        default:
                            await args.DeadLetterMessageAsync(args.Message, "ProcessingError", "Message processing rejected by handler.", args.CancellationToken).ConfigureAwait(false);
                            break;
                    }
                }
                catch (ServiceBusException ex) when (ex.Reason == ServiceBusFailureReason.MessageLockLost)
                {
                    AzureServiceBusLog.PeekLockExpired(_logger, ex, meta.MessageId, destination, ackResult);
                }
            };

            processor.ProcessErrorAsync += args =>
            {
                AzureServiceBusLog.ProcessorError(_logger, args.Exception, destination, args.ErrorSource);
                return Task.CompletedTask;
            };

            await processor.StartProcessingAsync(cancellationToken).ConfigureAwait(false);
            _processors[destination] = processor;

            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AzureServiceBusLog.SubscribeFailed(_logger, ex, destination);
            return Result.Failure(Error.Failure(
                code: "AzureServiceBus.SubscribeFailed",
                description: $"Failed to subscribe to '{destination}': {sanitized}"));
        }
    }

    /// <summary>
    /// Asynchronously stops active Service Bus processors, disposes senders, and closes the underlying <see cref="ServiceBusClient"/>.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous disposal operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        var processors = _processors.Values.ToArray();
        _processors.Clear();
        foreach (var processor in processors)
        {
            await processor.StopProcessingAsync().ConfigureAwait(false);
            await processor.DisposeAsync().ConfigureAwait(false);
        }

        var senders = _senders.Values.ToArray();
        _senders.Clear();
        foreach (var sender in senders)
        {
            await sender.DisposeAsync().ConfigureAwait(false);
        }

        await _client.DisposeAsync().ConfigureAwait(false);
    }

    /// <summary>
    /// Initiates asynchronous disposal of processors, senders, and the <see cref="ServiceBusClient"/> without blocking the calling thread.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; prefer <see cref="DisposeAsync"/> when awaiting shutdown completion is required.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        var processors = _processors.Values.ToArray();
        _processors.Clear();

        var senders = _senders.Values.ToArray();
        _senders.Clear();

        _ = DisposeOrderedAsync(processors, senders, _client);
    }

    private static async Task DisposeOrderedAsync(
        ServiceBusProcessor[] processors,
        ServiceBusSender[] senders,
        ServiceBusClient client)
    {
        foreach (var processor in processors)
        {
            try
            {
                await processor.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        foreach (var sender in senders)
        {
            try
            {
                await sender.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        try
        {
            await client.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }
}
