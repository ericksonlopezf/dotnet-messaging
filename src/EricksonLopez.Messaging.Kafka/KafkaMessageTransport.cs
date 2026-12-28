// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Confluent.Kafka;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Transport.Kafka;

using AppMessageMetadata = EricksonLopez.Messaging.Contracts.TransportMessageMetadata;
using AppResult = EricksonLopez.Result.Result;

/// <summary>
/// Provides an Apache Kafka message transport driver implementing <see cref="IMessageTransport"/> and <see cref="ITransportReadinessCheck"/>.
/// </summary>
public sealed class KafkaMessageTransport : IMessageTransport, ITransportReadinessCheck, IAsyncDisposable, IDisposable
{
    private readonly KafkaTransportOptions _options;
    private readonly ILogger<KafkaMessageTransport> _logger;
    private readonly IProducer<string, byte[]> _producer;
    private readonly Func<ConsumerConfig, IConsumer<string, byte[]>> _consumerFactory;
    private readonly ConcurrentDictionary<string, CancellationTokenSource> _subscriptions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, Task> _backgroundTasks = new(StringComparer.Ordinal);
    internal ConcurrentDictionary<TopicPartition, PartitionOffsetTracker> PartitionTrackers { get; } = new();
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="KafkaMessageTransport"/> class with the specified options, producer, consumer factory, and logger.
    /// </summary>
    /// <param name="options">The Kafka transport configuration options, if specified.</param>
    /// <param name="producer">The explicit Kafka producer instance, if specified.</param>
    /// <param name="consumerFactory">The factory for creating Kafka consumer instances, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    public KafkaMessageTransport(
        IOptions<KafkaTransportOptions>? options = null,
        IProducer<string, byte[]>? producer = null,
        Func<ConsumerConfig, IConsumer<string, byte[]>>? consumerFactory = null,
        ILogger<KafkaMessageTransport>? logger = null)
    {
        _options = options?.Value ?? new KafkaTransportOptions();
        _logger = logger ?? NullLogger<KafkaMessageTransport>.Instance;
        _consumerFactory = consumerFactory ?? BuildConsumer;

        if (producer is not null)
        {
            _producer = producer;
        }
        else
        {
            var config = new ProducerConfig
            {
                BootstrapServers = _options.BootstrapServers,
                ClientId = _options.ClientId,
                Acks = _options.Acks,
                EnableIdempotence = _options.EnableIdempotence
            };
            ApplySecurityConfig(config, _options);
            _producer = new ProducerBuilder<string, byte[]>(config).Build();
        }
    }

    private IConsumer<string, byte[]> BuildConsumer(ConsumerConfig config)
    {
        return new ConsumerBuilder<string, byte[]>(config)
            .SetPartitionsRevokedHandler((_, partitions) => HandlePartitionsRevoked(partitions))
            .SetPartitionsLostHandler((_, partitions) => HandlePartitionsRevoked(partitions))
            .Build();
    }

    internal void HandlePartitionsRevoked(IEnumerable<TopicPartitionOffset> revokedPartitions)
    {
        if (revokedPartitions is null)
        {
            return;
        }

        foreach (var tpo in revokedPartitions)
        {
            PartitionTrackers.TryRemove(tpo.TopicPartition, out _);
        }
    }

    internal static void ApplySecurityConfig(ClientConfig config, KafkaTransportOptions options)
    {
        if (options.SecurityProtocol.HasValue)
        {
            config.SecurityProtocol = options.SecurityProtocol.Value;
        }
        if (options.SaslMechanism.HasValue)
        {
            config.SaslMechanism = options.SaslMechanism.Value;
        }
        if (!string.IsNullOrWhiteSpace(options.SaslUsername))
        {
            config.SaslUsername = options.SaslUsername;
        }
        if (!string.IsNullOrWhiteSpace(options.SaslPassword))
        {
            config.SaslPassword = options.SaslPassword;
        }
        if (!string.IsNullOrWhiteSpace(options.SslCaLocation))
        {
            config.SslCaLocation = options.SslCaLocation;
        }
    }

    /// <inheritdoc />
    public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (_disposed)
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("Kafka message transport has been disposed."));
        }

        if (string.IsNullOrWhiteSpace(_options.BootstrapServers) || _producer is null)
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("Kafka message transport is not configured with valid bootstrap servers."));
        }

        return ValueTask.FromResult(HealthCheckResult.Healthy("Kafka producer handle is active and ready."));
    }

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
            var headers = new Headers();
            if (metadata.Headers is not null)
            {
                foreach (var (key, value) in metadata.Headers)
                {
                    if (!ReservedMessageHeaders.IsReserved(key))
                    {
                        headers.Add(key, Encoding.UTF8.GetBytes(value));
                    }
                }
            }

            if (!string.IsNullOrWhiteSpace(metadata.MessageId))
            {
                headers.Add("message-id", Encoding.UTF8.GetBytes(metadata.MessageId));
            }
            if (!string.IsNullOrWhiteSpace(metadata.MessageType))
            {
                headers.Add("message-type", Encoding.UTF8.GetBytes(metadata.MessageType));
            }
            if (!string.IsNullOrWhiteSpace(metadata.CorrelationId))
            {
                headers.Add("correlation-id", Encoding.UTF8.GetBytes(metadata.CorrelationId));
            }
            if (!string.IsNullOrWhiteSpace(metadata.TenantId))
            {
                headers.Add("tenant-id", Encoding.UTF8.GetBytes(metadata.TenantId));
            }
            if (!string.IsNullOrWhiteSpace(metadata.TraceParent))
            {
                headers.Add("traceparent", Encoding.UTF8.GetBytes(metadata.TraceParent));
            }
            if (!string.IsNullOrWhiteSpace(metadata.CausationId))
            {
                headers.Add("causation-id", Encoding.UTF8.GetBytes(metadata.CausationId));
            }
            if (!string.IsNullOrWhiteSpace(metadata.ContentType))
            {
                headers.Add("content-type", Encoding.UTF8.GetBytes(metadata.ContentType));
            }
            if (metadata.SchemaVersion > 1)
            {
                headers.Add("schema-version", Encoding.UTF8.GetBytes(metadata.SchemaVersion.ToString(CultureInfo.InvariantCulture)));
            }

            byte[] valueBytes;
            if (MemoryMarshal.TryGetArray(payload, out var segment) &&
                segment.Count == segment.Array!.Length)
            {
                valueBytes = segment.Array;
            }
            else
            {
                valueBytes = payload.ToArray();
            }

            var messageKey = metadata.PartitionKey;
            if (string.IsNullOrWhiteSpace(messageKey))
            {
                messageKey = !string.IsNullOrWhiteSpace(metadata.MessageId) ? metadata.MessageId : Guid.NewGuid().ToString("N");
            }

            var kafkaMessage = new Message<string, byte[]>
            {
                Key = messageKey,
                Value = valueBytes,
                Headers = headers,
                Timestamp = new Timestamp(metadata.Timestamp)
            };

            var deliveryReport = await _producer.ProduceAsync(destination, kafkaMessage, cancellationToken).ConfigureAwait(false);
            if (deliveryReport.Status == PersistenceStatus.NotPersisted ||
                (_options.RejectPossiblyPersisted && deliveryReport.Status == PersistenceStatus.PossiblyPersisted))
            {
                return AppResult.Failure(EricksonLopez.Result.Error.Failure(
                    "Kafka.PublishFailed",
                    $"Message was not persisted to topic {destination} (status: {deliveryReport.Status})."));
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
            KafkaLog.PublishFailed(_logger, ex, destination);
            return AppResult.Failure(EricksonLopez.Result.Error.Failure("Kafka.ProduceException", sanitized));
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

        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = _options.BootstrapServers,
            GroupId = _options.GroupId,
            EnableAutoCommit = _options.EnableAutoCommit,
            AutoOffsetReset = _options.AutoOffsetReset
        };
        ApplySecurityConfig(consumerConfig, _options);

        var task = Task.Run(async () =>
        {
            using var consumer = _consumerFactory(consumerConfig);
            consumer.Subscribe(destination);

            var maxConcurrency = Math.Max(1, options.MaxConcurrency);
            using var semaphore = maxConcurrency > 1 ? new SemaphoreSlim(maxConcurrency, maxConcurrency) : null;
            var inFlightTasks = new ConcurrentDictionary<Task, byte>();
            var consumerSyncLock = new Lock();
            CancellationTokenSource? activePollCts = null;

            void WakePollLoop()
            {
                var currentPoll = Volatile.Read(ref activePollCts);
                if (currentPoll is not null)
                {
                    try
                    {
                        currentPoll.Cancel();
                    }
                    catch (ObjectDisposedException)
                    {
                        // Poll iteration already finished.
                    }
                }
            }

            try
            {
                while (!cts.Token.IsCancellationRequested)
                {
                    ConsumeResult<string, byte[]>? consumeResult;
                    using var pollCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
                    Volatile.Write(ref activePollCts, pollCts);
                    pollCts.CancelAfter(50);

                    try
                    {
                        lock (consumerSyncLock)
                        {
                            consumeResult = consumer.Consume(pollCts.Token);
                        }
                    }
                    catch (OperationCanceledException) when (pollCts.IsCancellationRequested && !cts.Token.IsCancellationRequested)
                    {
                        continue;
                    }
                    finally
                    {
                        Interlocked.CompareExchange(ref activePollCts, null, pollCts);
                    }

                    if (consumeResult?.Message is not null)
                    {
                        var headersDict = new Dictionary<string, string>(StringComparer.Ordinal);
                        if (consumeResult.Message.Headers is not null)
                        {
                            foreach (var h in consumeResult.Message.Headers)
                            {
                                if (h.GetValueBytes() is { } bytes)
                                {
                                    headersDict[h.Key] = Encoding.UTF8.GetString(bytes);
                                }
                            }
                        }

                        var timestamp = consumeResult.Message.Timestamp.Type != TimestampType.NotAvailable
                            ? new DateTimeOffset(DateTime.SpecifyKind(consumeResult.Message.Timestamp.UtcDateTime, DateTimeKind.Utc))
                            : DateTimeOffset.UtcNow;

                        var metadata = new AppMessageMetadata(
                            MessageId: GetHeaderValue(consumeResult.Message.Headers, "message-id") ?? Guid.NewGuid().ToString("N"),
                            MessageType: GetHeaderValue(consumeResult.Message.Headers, "message-type") ?? "KafkaMessage",
                            Timestamp: timestamp,
                            CorrelationId: GetHeaderValue(consumeResult.Message.Headers, "correlation-id") ?? Guid.NewGuid().ToString("N"),
                            CausationId: GetHeaderValue(consumeResult.Message.Headers, "causation-id"),
                            TraceParent: GetHeaderValue(consumeResult.Message.Headers, "traceparent"),
                            TenantId: GetHeaderValue(consumeResult.Message.Headers, "tenant-id"),
                            PartitionKey: consumeResult.Message.Key,
                            ContentType: GetHeaderValue(consumeResult.Message.Headers, "content-type") ?? "application/json",
                            SchemaVersion: int.TryParse(GetHeaderValue(consumeResult.Message.Headers, "schema-version"), NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) && v > 0 ? v : 1,
                            Headers: headersDict);

                        if (semaphore is null)
                        {
                            var ackResult = await messageHandler(consumeResult.Message.Value, metadata, cts.Token).ConfigureAwait(false);
                            if (!_options.EnableAutoCommit)
                            {
                                if (ackResult == TransportAckResult.Ack || ackResult == TransportAckResult.DeadLetter)
                                {
                                    try
                                    {
                                        lock (consumerSyncLock)
                                        {
                                            consumer.Commit(consumeResult);
                                        }
                                    }
                                    catch (KafkaException ex)
                                    {
                                        KafkaLog.OffsetCommitFailed(_logger, ex, destination);
                                    }
                                }
                                else if (ackResult == TransportAckResult.NackRequeue)
                                {
                                    try
                                    {
                                        lock (consumerSyncLock)
                                        {
                                            consumer.Seek(consumeResult.TopicPartitionOffset);
                                        }
                                    }
                                    catch (KafkaException ex)
                                    {
                                        KafkaLog.OffsetSeekFailed(_logger, ex, destination);
                                    }
                                }
                            }
                        }
                        else
                        {
                            var tracker = PartitionTrackers.GetOrAdd(
                                consumeResult.TopicPartition,
                                tp => new PartitionOffsetTracker(
                                    _options.MaxPendingOffsetsPerPartition,
                                    _options.AllowOffsetGapBridgingOnOverflow,
                                    (gapStart, gapEnd) => KafkaLog.OffsetGapBridged(_logger, gapStart, gapEnd, tp)));
                            tracker.Track(consumeResult.Offset.Value);

                            await semaphore.WaitAsync(cts.Token).ConfigureAwait(false);
                            var capturedResult = consumeResult;
                            var workerTask = Task.Run(async () =>
                            {
                                try
                                {
                                    var ackResult = await messageHandler(capturedResult.Message.Value, metadata, cts.Token).ConfigureAwait(false);
                                    if ((ackResult == TransportAckResult.Ack || ackResult == TransportAckResult.DeadLetter) && !_options.EnableAutoCommit)
                                    {
                                        if (PartitionTrackers.TryGetValue(capturedResult.TopicPartition, out var activeTracker) &&
                                            ReferenceEquals(activeTracker, tracker))
                                        {
                                            var nextOffset = tracker.MarkCompleted(capturedResult.Offset.Value);
                                            if (nextOffset.HasValue)
                                            {
                                                WakePollLoop();
                                                try
                                                {
                                                    lock (consumerSyncLock)
                                                    {
                                                        if (PartitionTrackers.TryGetValue(capturedResult.TopicPartition, out var stillOwned) &&
                                                            ReferenceEquals(stillOwned, tracker))
                                                        {
                                                            consumer.Commit([new TopicPartitionOffset(capturedResult.TopicPartition, new Offset(nextOffset.Value))]);
                                                        }
                                                    }
                                                }
                                                catch (KafkaException ex)
                                                {
                                                    KafkaLog.ConcurrentOffsetCommitFailed(_logger, ex, capturedResult.TopicPartition, nextOffset.Value);
                                                }
                                            }
                                        }
                                    }
                                    else if (!_options.EnableAutoCommit)
                                    {
                                        tracker.MarkFailed(capturedResult.Offset.Value);
                                    }
                                }
                                catch
                                {
                                    if (!_options.EnableAutoCommit)
                                    {
                                        tracker.MarkFailed(capturedResult.Offset.Value);
                                    }
                                }
                                finally
                                {
                                    semaphore.Release();
                                }
                            }, cts.Token);

                            inFlightTasks.TryAdd(workerTask, 0);
                            _ = workerTask.ContinueWith(t => inFlightTasks.TryRemove(t, out _), TaskContinuationOptions.ExecuteSynchronously);
                        }
                    }
                }
            }
            catch (OperationCanceledException)
            {
                // Cancellation requested during shutdown.
            }
            catch (Exception ex)
            {
                KafkaLog.StreamProcessingError(_logger, ex, destination);
            }
            finally
            {
                if (!inFlightTasks.IsEmpty)
                {
                    try
                    {
                        await Task.WhenAll(inFlightTasks.Keys).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                    }
                }

                lock (consumerSyncLock)
                {
                    consumer.Close();
                }
            }
        }, cts.Token);

        _backgroundTasks[destination] = task;

        return ValueTask.FromResult(AppResult.Success());
    }

    private static string? GetHeaderValue(Headers? headers, string key)
    {
        if (headers is not null && headers.TryGetLastBytes(key, out var bytes) && bytes is not null)
        {
            return Encoding.UTF8.GetString(bytes);
        }

        return null;
    }

    /// <summary>
    /// Asynchronously cancels active consumer subscriptions, flushes pending producer records, and disposes the Kafka producer.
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
        PartitionTrackers.Clear();

        try
        {
            _producer.Flush(TimeSpan.FromSeconds(5));
        }
        catch (Exception)
        {
            // Ignore flush errors during disposal.
        }

        _producer.Dispose();
    }

    /// <summary>
    /// Cancels active consumer subscriptions and disposes the Kafka producer.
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

        _producer.Dispose();
    }
}
