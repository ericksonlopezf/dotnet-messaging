// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Transport.RabbitMQ;

using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using global::RabbitMQ.Client;
using global::RabbitMQ.Client.Events;
using global::RabbitMQ.Client.Exceptions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

/// <summary>
/// Provides a RabbitMQ message transport driver implementing <see cref="IMessageTransport"/> and <see cref="ITransportReadinessCheck"/>.
/// </summary>
public sealed class RabbitMqMessageTransport : IMessageTransport, ITransportReadinessCheck, IAsyncDisposable, IDisposable
{
    private readonly RabbitMqTransportOptions _options;
    private readonly ILogger<RabbitMqMessageTransport> _logger;
    private readonly IConnectionFactory _connectionFactory;
    private IConnection? _connection;
    private readonly SemaphoreSlim _initLock = new(1, 1);
    private readonly SemaphoreSlim _publishLock;
    private readonly ConcurrentQueue<IChannel> _publishChannelPool = new();
    private readonly ConcurrentBag<(IChannel Channel, SemaphoreSlim AckLock)> _consumerChannels = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private bool _disposed;

    /// <summary>
    /// Initializes a new instance of the <see cref="RabbitMqMessageTransport"/> class with the specified options, connection factory, and logger.
    /// </summary>
    /// <param name="options">The RabbitMQ transport configuration options, if specified.</param>
    /// <param name="connectionFactory">The explicit RabbitMQ connection factory, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    public RabbitMqMessageTransport(
        IOptions<RabbitMqTransportOptions>? options = null,
        IConnectionFactory? connectionFactory = null,
        ILogger<RabbitMqMessageTransport>? logger = null)
    {
        _options = options?.Value ?? new RabbitMqTransportOptions();
        var maxPoolConcurrency = Math.Max(1, Environment.ProcessorCount * 2);
        _publishLock = new SemaphoreSlim(maxPoolConcurrency, maxPoolConcurrency);
        _logger = logger ?? NullLogger<RabbitMqMessageTransport>.Instance;
        _connectionFactory = connectionFactory ?? CreateConnectionFactory(_options);
    }

    private static ConnectionFactory CreateConnectionFactory(RabbitMqTransportOptions options)
    {
        var factory = new ConnectionFactory
        {
            HostName = options.HostName,
            Port = options.Port,
            VirtualHost = options.VirtualHost,
            UserName = options.UserName,
            Password = options.Password,
            AutomaticRecoveryEnabled = options.AutomaticRecoveryEnabled,
            TopologyRecoveryEnabled = options.TopologyRecoveryEnabled,
            NetworkRecoveryInterval = options.NetworkRecoveryInterval
        };

        if (options.Uri is not null)
        {
            factory.Uri = options.Uri;
        }

        if (options.UseSsl)
        {
            factory.Ssl = new SslOption
            {
                Enabled = true,
                ServerName = string.IsNullOrWhiteSpace(options.SslServerName) ? options.HostName : options.SslServerName
            };
        }

        return factory;
    }

    /// <inheritdoc />
    public async ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        if (_disposed)
        {
            return HealthCheckResult.Unhealthy("RabbitMQ message transport has been disposed.");
        }

        try
        {
            var connection = await EnsureOpenConnectionAsync(cancellationToken).ConfigureAwait(false);
            return connection.CloseReason is null
                ? HealthCheckResult.Healthy("RabbitMQ connection is active and ready.")
                : HealthCheckResult.Unhealthy("RabbitMQ connection is closed.");
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy($"RabbitMQ readiness probe failed: {SecretRedactor.Sanitize(ex.Message)}");
        }
    }

    private async ValueTask<IConnection> EnsureOpenConnectionAsync(CancellationToken cancellationToken)
    {
        var existing = _connection;
        if (existing is not null && existing.CloseReason is null)
        {
            return existing;
        }

        await _initLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_connection is null || _connection.CloseReason is not null)
            {
                _connection?.Dispose();
                _connection = await _connectionFactory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
            }

            return _connection;
        }
        finally
        {
            _initLock.Release();
        }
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
            var props = new BasicProperties
            {
                MessageId = metadata.MessageId,
                CorrelationId = metadata.CorrelationId,
                Type = metadata.MessageType,
                ContentType = metadata.ContentType ?? "application/json",
                DeliveryMode = _options.PersistentDelivery ? DeliveryModes.Persistent : DeliveryModes.Transient,
                Timestamp = new AmqpTimestamp(metadata.Timestamp.ToUnixTimeSeconds())
            };

            Dictionary<string, object?>? headers = null;
            if (!string.IsNullOrWhiteSpace(metadata.TraceParent))
            {
                (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))["traceparent"] = metadata.TraceParent;
            }
            if (!string.IsNullOrWhiteSpace(metadata.CausationId))
            {
                (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))["causation-id"] = metadata.CausationId;
            }
            if (!string.IsNullOrWhiteSpace(metadata.TenantId))
            {
                (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))["tenant-id"] = metadata.TenantId;
            }
            if (!string.IsNullOrWhiteSpace(metadata.PartitionKey))
            {
                (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))["partition-key"] = metadata.PartitionKey;
            }
            if (metadata.SchemaVersion > 1)
            {
                (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))["schema-version"] =
                    metadata.SchemaVersion.ToString(CultureInfo.InvariantCulture);
            }

            if (metadata.Headers is not null)
            {
                foreach (var pair in metadata.Headers)
                {
                    if (!ReservedMessageHeaders.IsReserved(pair.Key))
                    {
                        (headers ??= new Dictionary<string, object?>(StringComparer.Ordinal))[pair.Key] = pair.Value;
                    }
                }
            }

            if (headers is { Count: > 0 })
            {
                props.Headers = headers;
            }

            var exchange = _options.ExchangeName;
            var routingKey = destination;

            await _publishLock.WaitAsync(cancellationToken).ConfigureAwait(false);
            IChannel? rentedChannel = null;
            try
            {
                while (_publishChannelPool.TryDequeue(out var candidate))
                {
                    if (candidate.IsOpen)
                    {
                        rentedChannel = candidate;
                        break;
                    }

                    candidate.Dispose();
                }

                if (rentedChannel is null)
                {
                    await _initLock.WaitAsync(cancellationToken).ConfigureAwait(false);
                    try
                    {
                        if (_connection is null || _connection.CloseReason is not null)
                        {
                            _connection?.Dispose();
                            _connection = await _connectionFactory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                        }

                        var channelOptions = _options.EnablePublisherConfirms
                            ? new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true)
                            : null;
                        rentedChannel = await _connection.CreateChannelAsync(channelOptions, cancellationToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        _initLock.Release();
                    }
                }

                await rentedChannel.BasicPublishAsync(
                    exchange: exchange,
                    routingKey: routingKey,
                    mandatory: false,
                    basicProperties: props,
                    body: payload,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                if (rentedChannel is not null && rentedChannel.IsOpen && !_disposed)
                {
                    _publishChannelPool.Enqueue(rentedChannel);
                }
                else
                {
                    rentedChannel?.Dispose();
                }

                _publishLock.Release();
            }

            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            RabbitMqLog.PublishFailed(_logger, ex, destination);
            return Result.Failure(Error.Failure(
                code: "RabbitMQ.PublishFailed",
                description: $"Failed to publish message to '{destination}': {sanitized}"));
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
            var conn = await EnsureOpenConnectionAsync(cancellationToken).ConfigureAwait(false);

            var dispatchConcurrency = (ushort)Math.Clamp(options.MaxConcurrency, 1, ushort.MaxValue);
            var consumerChannelOptions = new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                outstandingPublisherConfirmationsRateLimiter: null,
                consumerDispatchConcurrency: dispatchConcurrency);

            var consumerChannel = await conn.CreateChannelAsync(consumerChannelOptions, cancellationToken).ConfigureAwait(false);
            var ackLock = new SemaphoreSlim(1, 1);
            _consumerChannels.Add((consumerChannel, ackLock));

            if (options.PrefetchCount > 0)
            {
                var clampedPrefetch = (ushort)Math.Clamp(options.PrefetchCount, 1, ushort.MaxValue);
                await consumerChannel.BasicQosAsync(
                    prefetchSize: 0,
                    prefetchCount: clampedPrefetch,
                    global: false,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }

            var consumer = new AsyncEventingBasicConsumer(consumerChannel);
            consumer.ReceivedAsync += async (_, ea) =>
            {
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                    ea.CancellationToken,
                    _shutdownCts.Token);
                var messageCt = linkedCts.Token;

                var headers = new Dictionary<string, string>(StringComparer.Ordinal);
                if (ea.BasicProperties.Headers is not null)
                {
                    foreach (var pair in ea.BasicProperties.Headers)
                    {
                        if (pair.Value is byte[] bytes)
                        {
                            headers[pair.Key] = Encoding.UTF8.GetString(bytes);
                        }
                        else if (pair.Value is not null)
                        {
                            headers[pair.Key] = pair.Value.ToString() ?? string.Empty;
                        }
                    }
                }

                headers.TryGetValue("traceparent", out var traceParent);
                headers.TryGetValue("causation-id", out var causationId);
                headers.TryGetValue("tenant-id", out var tenantId);
                headers.TryGetValue("partition-key", out var partitionKey);
                var schemaVersion = headers.TryGetValue("schema-version", out var sVer) &&
                    int.TryParse(sVer, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedVer) &&
                    parsedVer > 0
                    ? parsedVer
                    : 1;

                var timestamp = ea.BasicProperties.Timestamp.UnixTime > 0
                    ? DateTimeOffset.FromUnixTimeSeconds(ea.BasicProperties.Timestamp.UnixTime)
                    : DateTimeOffset.UtcNow;

                var meta = new TransportMessageMetadata(
                    MessageId: ea.BasicProperties.MessageId ?? Guid.NewGuid().ToString("N"),
                    MessageType: ea.BasicProperties.Type ?? "application/octet-stream",
                    Timestamp: timestamp,
                    CorrelationId: ea.BasicProperties.CorrelationId ?? Guid.NewGuid().ToString("N"),
                    CausationId: causationId,
                    TraceParent: traceParent,
                    TenantId: tenantId,
                    PartitionKey: partitionKey,
                    ContentType: ea.BasicProperties.ContentType ?? "application/json",
                    SchemaVersion: schemaVersion,
                    Headers: headers);

                TransportAckResult ackResult;
                try
                {
                    ackResult = await messageHandler(ea.Body, meta, messageCt).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
                {
                    ackResult = TransportAckResult.NackRequeue;
                }

                try
                {
                    await ackLock.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                    try
                    {
                        switch (ackResult)
                        {
                            case TransportAckResult.Ack:
                                await consumerChannel.BasicAckAsync(ea.DeliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
                                break;
                            case TransportAckResult.NackRequeue:
                                await consumerChannel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: true, CancellationToken.None).ConfigureAwait(false);
                                break;
                            default:
                                await consumerChannel.BasicNackAsync(ea.DeliveryTag, multiple: false, requeue: false, CancellationToken.None).ConfigureAwait(false);
                                break;
                        }
                    }
                    finally
                    {
                        ackLock.Release();
                    }
                }
                catch (AlreadyClosedException ex)
                {
                    RabbitMqLog.ChannelClosedBeforeAck(_logger, ex, ea.DeliveryTag);
                }
                catch (ObjectDisposedException)
                {
                    // Transport is shutting down.
                }
            };

            await consumerChannel.BasicConsumeAsync(
                queue: destination,
                autoAck: false,
                consumerTag: string.Empty,
                noLocal: false,
                exclusive: false,
                arguments: null,
                consumer: consumer,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            return Result.Success();
        }
        catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
        {
            var sanitized = SecretRedactor.Sanitize(ex.Message);
            RabbitMqLog.SubscribeFailed(_logger, ex, destination);
            return Result.Failure(Error.Failure(
                code: "RabbitMQ.SubscribeFailed",
                description: $"Failed to subscribe to queue '{destination}': {sanitized}"));
        }
    }

    /// <summary>
    /// Asynchronously closes consumer and pooled publish channels, closes the AMQP connection, and releases synchronization semaphores.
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

        await _shutdownCts.CancelAsync().ConfigureAwait(false);
        _shutdownCts.Dispose();

        while (_consumerChannels.TryTake(out var entry))
        {
            try
            {
                await entry.Channel.CloseAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Ignore close failures during shutdown.
            }

            entry.Channel.Dispose();
            entry.AckLock.Dispose();
        }

        while (_publishChannelPool.TryDequeue(out var poolChannel))
        {
            try
            {
                await poolChannel.CloseAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Ignore close failures during shutdown.
            }

            poolChannel.Dispose();
        }

        if (_connection is not null)
        {
            try
            {
                await _connection.CloseAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Ignore close failures during shutdown.
            }

            _connection.Dispose();
        }

        _initLock.Dispose();
        _publishLock.Dispose();
    }

    /// <summary>
    /// Cancels active consumption, disposes pooled channels, closes the AMQP connection, and releases synchronization semaphores.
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

        _shutdownCts.Cancel();
        _shutdownCts.Dispose();

        while (_consumerChannels.TryTake(out var entry))
        {
            entry.Channel.Dispose();
            entry.AckLock.Dispose();
        }

        while (_publishChannelPool.TryDequeue(out var poolChannel))
        {
            poolChannel.Dispose();
        }

        _connection?.Dispose();
        _initLock.Dispose();
        _publishLock.Dispose();
    }
}
