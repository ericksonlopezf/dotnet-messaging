// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Amazon;
using Amazon.SQS;
using Amazon.SQS.Model;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Transport.AwsSqs;

using AppMessageMetadata = EricksonLopez.Messaging.Contracts.TransportMessageMetadata;
using AppResult = EricksonLopez.Result.Result;

/// <summary>
/// Provides an AWS SQS message transport driver implementing <see cref="IMessageTransport"/>, <see cref="IBatchMessageTransport"/>, and <see cref="ITransportReadinessCheck"/>.
/// </summary>
public sealed class AwsSqsMessageTransport : IBatchMessageTransport, ITransportReadinessCheck, IAsyncDisposable, IDisposable
{
    private const string StringDataType = "String";
    private const string OverflowHeadersAttributeKey = "_elm_headers";
    private const int MaxSqsMessageAttributes = 10;
    private const int MaxSqsBatchSize = 10;

    private readonly AwsSqsTransportOptions _options;
    private readonly ILogger<AwsSqsMessageTransport> _logger;
    private readonly IAmazonSQS _sqsClient;
    private readonly ConcurrentDictionary<string, CancellationTokenSource> _subscriptions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Task> _backgroundTasks = new(StringComparer.Ordinal);
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="AwsSqsMessageTransport"/> class with the specified options, SQS client, and logger.
    /// </summary>
    /// <param name="options">The AWS SQS transport configuration options, if specified.</param>
    /// <param name="sqsClient">The explicit Amazon SQS client instance, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    public AwsSqsMessageTransport(
        IOptions<AwsSqsTransportOptions>? options = null,
        IAmazonSQS? sqsClient = null,
        ILogger<AwsSqsMessageTransport>? logger = null)
    {
        _options = options?.Value ?? new AwsSqsTransportOptions();
        _logger = logger ?? NullLogger<AwsSqsMessageTransport>.Instance;

        if (sqsClient is not null)
        {
            _sqsClient = sqsClient;
        }
        else
        {
            var config = new AmazonSQSConfig();
            if (!string.IsNullOrWhiteSpace(_options.ServiceUrl))
            {
                config.ServiceURL = _options.ServiceUrl;
            }
            else
            {
                config.RegionEndpoint = RegionEndpoint.GetBySystemName(_options.Region);
            }

            _sqsClient = new AmazonSQSClient(config);
        }
    }

    /// <inheritdoc />
    public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_disposed)
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("AWS SQS message transport has been disposed."));
        }

        if (_sqsClient is null || (string.IsNullOrWhiteSpace(_options.ServiceUrl) && string.IsNullOrWhiteSpace(_options.Region)))
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("AWS SQS message transport lacks a configured region or service URL."));
        }

        return ValueTask.FromResult(HealthCheckResult.Healthy("AWS SQS client is active and ready."));
    }

    private string EncodePayload(ReadOnlyMemory<byte> payload)
    {
        if (_options.UseRawJsonPayload)
        {
            return Encoding.UTF8.GetString(payload.Span);
        }

        return Convert.ToBase64String(payload.Span);
    }

    private static byte[] DecodePayload(string? body)
    {
        if (string.IsNullOrEmpty(body))
        {
            return [];
        }

        var buffer = new byte[body.Length];
        return Convert.TryFromBase64String(body, buffer, out var bytesWritten)
            ? buffer[..bytesWritten]
            : Encoding.UTF8.GetBytes(body);
    }

    private static Dictionary<string, MessageAttributeValue> BuildMessageAttributes(AppMessageMetadata metadata, bool isFifoQueue)
    {
        var attributes = new Dictionary<string, MessageAttributeValue>(StringComparer.Ordinal);

        if (!string.IsNullOrWhiteSpace(metadata.MessageId))
        {
            attributes["message-id"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.MessageId };
        }
        if (!string.IsNullOrWhiteSpace(metadata.MessageType))
        {
            attributes["message-type"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.MessageType };
        }
        if (!string.IsNullOrWhiteSpace(metadata.CorrelationId))
        {
            attributes["correlation-id"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.CorrelationId };
        }
        if (!string.IsNullOrWhiteSpace(metadata.TenantId))
        {
            attributes["tenant-id"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.TenantId };
        }
        if (!string.IsNullOrWhiteSpace(metadata.TraceParent))
        {
            attributes["traceparent"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.TraceParent };
        }
        if (!string.IsNullOrWhiteSpace(metadata.CausationId))
        {
            attributes["causation-id"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.CausationId };
        }
        if (!string.IsNullOrWhiteSpace(metadata.ContentType))
        {
            attributes["content-type"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.ContentType };
        }
        if (metadata.SchemaVersion > 1)
        {
            attributes["schema-version"] = new MessageAttributeValue
            {
                DataType = StringDataType,
                StringValue = metadata.SchemaVersion.ToString(CultureInfo.InvariantCulture)
            };
        }
        if (!isFifoQueue && !string.IsNullOrWhiteSpace(metadata.PartitionKey) && attributes.Count < MaxSqsMessageAttributes)
        {
            attributes["partition-key"] = new MessageAttributeValue { DataType = StringDataType, StringValue = metadata.PartitionKey };
        }

        if (metadata.Headers is not null)
        {
            Dictionary<string, string>? customHeaders = null;
            bool hasEmptyValue = false;

            foreach (var pair in metadata.Headers)
            {
                if (ReservedMessageHeaders.IsReserved(pair.Key))
                {
                    continue;
                }

                (customHeaders ??= new Dictionary<string, string>(StringComparer.Ordinal))[pair.Key] = pair.Value;
                if (string.IsNullOrEmpty(pair.Value))
                {
                    hasEmptyValue = true;
                }
            }

            if (customHeaders is not null)
            {
                if (!hasEmptyValue && attributes.Count + customHeaders.Count <= MaxSqsMessageAttributes)
                {
                    foreach (var pair in customHeaders)
                    {
                        attributes[pair.Key] = new MessageAttributeValue { DataType = StringDataType, StringValue = pair.Value };
                    }
                }
                else
                {
                    var packedJson = JsonSerializer.Serialize(customHeaders, MessagingJsonContext.Default.DictionaryStringString);
                    attributes[OverflowHeadersAttributeKey] = new MessageAttributeValue
                    {
                        DataType = StringDataType,
                        StringValue = packedJson
                    };
                }
            }
        }

        return attributes;
    }

    private static bool IsFifoQueue(string destination) =>
        destination.EndsWith(".fifo", StringComparison.OrdinalIgnoreCase);

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<AppResult> PublishRawAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        AppMessageMetadata metadata,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        try
        {
            var isFifo = IsFifoQueue(destination);
            var messageBody = EncodePayload(payload);
            var attributes = BuildMessageAttributes(metadata, isFifo);

            var request = new SendMessageRequest
            {
                QueueUrl = destination,
                MessageBody = messageBody,
                MessageAttributes = attributes
            };

            if (isFifo)
            {
                request.MessageGroupId = !string.IsNullOrWhiteSpace(metadata.PartitionKey) ? metadata.PartitionKey : "default";
                request.MessageDeduplicationId = !string.IsNullOrWhiteSpace(metadata.MessageId) ? metadata.MessageId : Guid.NewGuid().ToString("N");
            }

            await _sqsClient.SendMessageAsync(request, cancellationToken).ConfigureAwait(false);
            return AppResult.Success();
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AwsSqsLog.PublishFailed(_logger, ex, destination);
            return AppResult.Failure(EricksonLopez.Result.Error.Failure("AwsSqs.PublishFailed", sanitized));
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="batch"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public async ValueTask<AppResult> PublishBatchRawAsync(
        string destination,
        IReadOnlyList<(ReadOnlyMemory<byte> Payload, AppMessageMetadata Metadata)> batch,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(batch);

        if (batch.Count == 0)
        {
            return AppResult.Success();
        }

        try
        {
            var isFifo = IsFifoQueue(destination);
            var publishedCount = 0;

            for (var offset = 0; offset < batch.Count; offset += MaxSqsBatchSize)
            {
                var chunkCount = Math.Min(MaxSqsBatchSize, batch.Count - offset);
                var entries = new List<SendMessageBatchRequestEntry>(chunkCount);

                for (var i = 0; i < chunkCount; i++)
                {
                    var (payload, metadata) = batch[offset + i];
                    var entry = new SendMessageBatchRequestEntry
                    {
                        Id = $"m{offset + i}",
                        MessageBody = EncodePayload(payload),
                        MessageAttributes = BuildMessageAttributes(metadata, isFifo)
                    };

                    if (isFifo)
                    {
                        entry.MessageGroupId = !string.IsNullOrWhiteSpace(metadata.PartitionKey) ? metadata.PartitionKey : "default";
                        entry.MessageDeduplicationId = !string.IsNullOrWhiteSpace(metadata.MessageId) ? metadata.MessageId : Guid.NewGuid().ToString("N");
                    }

                    entries.Add(entry);
                }

                var batchRequest = new SendMessageBatchRequest
                {
                    QueueUrl = destination,
                    Entries = entries
                };

                var response = await _sqsClient.SendMessageBatchAsync(batchRequest, cancellationToken).ConfigureAwait(false);
                if (response?.Failed is { Count: > 0 } failedEntries)
                {
                    var succeededInChunk = chunkCount - failedEntries.Count;
                    publishedCount += Math.Max(0, succeededInChunk);
                    var firstFail = failedEntries[0];
                    return AppResult.Failure(EricksonLopez.Result.Error.Failure(
                        "AwsSqs.BatchPublishPartialFailure",
                        $"Published {publishedCount} of {batch.Count} messages to '{destination}' before SQS rejected {failedEntries.Count} entry(ies): [{firstFail.Code}] {SecretRedactor.Sanitize(firstFail.Message)}"));
                }

                publishedCount += chunkCount;
            }

            return AppResult.Success();
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            AwsSqsLog.BatchPublishFailed(_logger, ex, batch.Count, destination);
            return AppResult.Failure(EricksonLopez.Result.Error.Failure("AwsSqs.BatchPublishFailed", sanitized));
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="messageHandler"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public ValueTask<AppResult> SubscribeAsync(
        string destination,
        Func<ReadOnlyMemory<byte>, AppMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        TransportSubscriptionOptions options,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(messageHandler);
        ArgumentNullException.ThrowIfNull(options);

        if (_subscriptions.TryRemove(destination, out var previousCts))
        {
            try
            {
                previousCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        _subscriptions[destination] = cts;

        var task = Task.Run(async () =>
        {
            var receiveRequest = new ReceiveMessageRequest
            {
                QueueUrl = destination,
                WaitTimeSeconds = _options.WaitTimeSeconds,
                MaxNumberOfMessages = Math.Clamp(_options.MaxNumberOfMessages, 1, 10),
                MessageAttributeNames = ["All"],
                MessageSystemAttributeNames = ["SentTimestamp", "MessageGroupId"]
            };

            while (!cts.Token.IsCancellationRequested)
            {
                try
                {
                    var response = await _sqsClient.ReceiveMessageAsync(receiveRequest, cts.Token).ConfigureAwait(false);
                    if (response?.Messages is { Count: > 0 } messages)
                    {
                        var parallelOptions = new ParallelOptions
                        {
                            CancellationToken = cts.Token,
                            MaxDegreeOfParallelism = Math.Max(1, options.MaxConcurrency)
                        };

                        await Parallel.ForEachAsync(messages, parallelOptions, async (msg, ct) =>
                        {
                            var payloadBytes = DecodePayload(msg.Body);

                            var headersDict = new Dictionary<string, string>(StringComparer.Ordinal);
                            if (msg.MessageAttributes is not null)
                            {
                                foreach (var attr in msg.MessageAttributes)
                                {
                                    if (attr.Value?.StringValue is not null)
                                    {
                                        headersDict[attr.Key] = attr.Value.StringValue;
                                    }
                                }
                            }

                            if (headersDict.Remove(OverflowHeadersAttributeKey, out var packedJson) &&
                                !string.IsNullOrWhiteSpace(packedJson))
                            {
                                try
                                {
                                    var unpacked = JsonSerializer.Deserialize(packedJson, MessagingJsonContext.Default.DictionaryStringString);
                                    if (unpacked is not null)
                                    {
                                        foreach (var (k, v) in unpacked)
                                        {
                                            if (!ReservedMessageHeaders.IsReserved(k))
                                            {
                                                headersDict[k] = v;
                                            }
                                        }
                                    }
                                }
                                catch (JsonException)
                                {
                                    // Ignore malformed overflow header bag rather than poisoning payload deserialization.
                                }
                            }

                            var timestamp = DateTimeOffset.UtcNow;
                            string? systemGroupId = null;
                            if (msg.Attributes is not null)
                            {
                                if (msg.Attributes.TryGetValue("SentTimestamp", out var sentMs) &&
                                    long.TryParse(sentMs, NumberStyles.Integer, CultureInfo.InvariantCulture, out var epochMs) &&
                                    epochMs > 0)
                                {
                                    timestamp = DateTimeOffset.FromUnixTimeMilliseconds(epochMs);
                                }

                                msg.Attributes.TryGetValue("MessageGroupId", out systemGroupId);
                            }

                            var metadata = new AppMessageMetadata(
                                MessageId: headersDict.GetValueOrDefault("message-id") ?? msg.MessageId ?? Guid.NewGuid().ToString("N"),
                                MessageType: headersDict.GetValueOrDefault("message-type") ?? "AwsSqsMessage",
                                Timestamp: timestamp,
                                CorrelationId: headersDict.GetValueOrDefault("correlation-id") ?? Guid.NewGuid().ToString("N"),
                                CausationId: headersDict.GetValueOrDefault("causation-id"),
                                TraceParent: headersDict.GetValueOrDefault("traceparent"),
                                TenantId: headersDict.GetValueOrDefault("tenant-id"),
                                PartitionKey: headersDict.GetValueOrDefault("partition-key") ?? systemGroupId,
                                ContentType: headersDict.GetValueOrDefault("content-type") ?? "application/json",
                                SchemaVersion: int.TryParse(headersDict.GetValueOrDefault("schema-version"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedSchemaVer) && parsedSchemaVer > 0 ? parsedSchemaVer : 1,
                                Headers: headersDict);

                            var ackResult = await messageHandler(payloadBytes, metadata, ct).ConfigureAwait(false);
                            if (ackResult == TransportAckResult.Ack)
                            {
                                await _sqsClient.DeleteMessageAsync(destination, msg.ReceiptHandle, ct).ConfigureAwait(false);
                            }
                            else if (ackResult == TransportAckResult.NackRequeue)
                            {
                                try
                                {
                                    await _sqsClient.ChangeMessageVisibilityAsync(destination, msg.ReceiptHandle, visibilityTimeout: 0, CancellationToken.None).ConfigureAwait(false);
                                }
                                catch (Exception ex)
                                {
                                    AwsSqsLog.VisibilityResetFailed(_logger, ex, destination);
                                }
                            }
                        }).ConfigureAwait(false);
                    }
                }
                catch (OperationCanceledException)
                {
                    // Cancellation requested during shutdown.
                }
                catch (Exception ex)
                {
                    AwsSqsLog.PollingError(_logger, ex, destination);
                    await Task.Delay(1000, cts.Token).ConfigureAwait(false);
                }
            }
        }, cts.Token);

        _backgroundTasks[destination] = task;

        return ValueTask.FromResult(AppResult.Success());
    }

    /// <summary>
    /// Asynchronously cancels active queue subscriptions, awaits polling completion, and disposes the SQS client.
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

        foreach (var cts in _subscriptions.Values)
        {
            try
            {
                await cts.CancelAsync().ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        try
        {
            await Task.WhenAll(_backgroundTasks.Values).ConfigureAwait(false);
        }
        catch (Exception)
        {
        }

        foreach (var cts in _subscriptions.Values)
        {
            try
            {
                cts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        _subscriptions.Clear();
        _backgroundTasks.Clear();

        _sqsClient.Dispose();
    }

    /// <summary>
    /// Cancels active queue subscriptions and disposes the SQS client.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;

        foreach (var cts in _subscriptions.Values)
        {
            try
            {
                cts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        _sqsClient.Dispose();
    }
}
