// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Result = EricksonLopez.Result.Result;

namespace EricksonLopez.Messaging.Dispatch;

/// <summary>
/// Provides message consumption management including endpoint subscriptions, concurrency limits, scoped execution, and graceful shutdown.
/// </summary>
public sealed class MessageConsumer : IMessageConsumer, IAsyncDisposable, IDisposable
{
    private readonly IMessageTransport _transport;
    private readonly IMessageDispatcher _dispatcher;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly ILogger<MessageConsumer> _logger;
    private readonly MessageConsumerOptions _options;
    private readonly List<string> _subscribedDestinations;
    private readonly CancellationTokenSource _cts = new();
    private int _inFlightCount;
    private TaskCompletionSource? _drainTcs;
    private readonly Lock _drainLock = new();
    private readonly Lock _destinationsLock = new();
    private volatile bool _isAcceptingMessages = true;
    private int _started;
    private bool _disposed;

    /// <summary>
    /// Gets the current number of in-flight messages being processed by this consumer instance.
    /// </summary>
    public int InFlightCount => Volatile.Read(ref _inFlightCount);

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageConsumer"/> class with the specified transport, dispatcher, and scope factory.
    /// </summary>
    /// <param name="transport">The message transport implementation.</param>
    /// <param name="dispatcher">The message dispatcher for processing received payloads.</param>
    /// <param name="scopeFactory">The service scope factory for creating message execution scopes.</param>
    /// <param name="subscribedDestinations">The collection of destination queues or topics to subscribe to, if specified.</param>
    /// <param name="registrations">The collection of discovered handler registrations, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    /// <param name="options">The consumer options, if specified.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transport"/>, <paramref name="dispatcher"/>, or <paramref name="scopeFactory"/> is <see langword="null"/>.</exception>
    public MessageConsumer(
        IMessageTransport transport,
        IMessageDispatcher dispatcher,
        IServiceScopeFactory scopeFactory,
        IEnumerable<string>? subscribedDestinations,
        IEnumerable<IHandlerRegistration>? registrations,
        ILogger<MessageConsumer>? logger,
        IOptions<MessageConsumerOptions>? options)
        : this(transport, dispatcher, scopeFactory, subscribedDestinations, registrations, logger, options, upcasters: null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageConsumer"/> class with the specified transport, dispatcher, scope factory, and upcasters.
    /// </summary>
    /// <param name="transport">The message transport implementation.</param>
    /// <param name="dispatcher">The message dispatcher for processing received payloads.</param>
    /// <param name="scopeFactory">The service scope factory for creating message execution scopes.</param>
    /// <param name="subscribedDestinations">The collection of destination queues or topics to subscribe to, if specified.</param>
    /// <param name="registrations">The collection of discovered handler registrations, if specified.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    /// <param name="options">The consumer options, if specified.</param>
    /// <param name="upcasters">The collection of registered message upcasters whose legacy source destinations should be subscribed, if specified.</param>
    /// <exception cref="ArgumentNullException"><paramref name="transport"/>, <paramref name="dispatcher"/>, or <paramref name="scopeFactory"/> is <see langword="null"/>.</exception>
    [ActivatorUtilitiesConstructor]
    public MessageConsumer(
        IMessageTransport transport,
        IMessageDispatcher dispatcher,
        IServiceScopeFactory scopeFactory,
        IEnumerable<string>? subscribedDestinations = null,
        IEnumerable<IHandlerRegistration>? registrations = null,
        ILogger<MessageConsumer>? logger = null,
        IOptions<MessageConsumerOptions>? options = null,
        IEnumerable<IMessageUpcasterInvoker>? upcasters = null)
    {
        _transport = transport ?? throw new ArgumentNullException(nameof(transport));
        _dispatcher = dispatcher ?? throw new ArgumentNullException(nameof(dispatcher));
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _logger = logger ?? NullLogger<MessageConsumer>.Instance;
        _options = options?.Value ?? new MessageConsumerOptions();
        _subscribedDestinations = subscribedDestinations != null ? new List<string>(subscribedDestinations) : new List<string>();

        if (registrations != null)
        {
            foreach (var reg in registrations)
            {
                if (reg is HandlerRegistrationBase baseReg && !_subscribedDestinations.Contains(baseReg.TypeName))
                {
                    _subscribedDestinations.Add(baseReg.TypeName);
                }
            }
        }

        if (upcasters != null)
        {
            foreach (var upcaster in upcasters)
            {
                var sourceDestination = ResolveTypeName(upcaster.SourceType);
                if (!string.IsNullOrWhiteSpace(sourceDestination) && !_subscribedDestinations.Contains(sourceDestination))
                {
                    _subscribedDestinations.Add(sourceDestination);
                }
            }
        }
    }

    private static string ResolveTypeName(Type type)
    {
        var attr = type.GetCustomAttribute<MessageTypeAttribute>();
        return attr?.TypeName ?? type.Name;
    }

    /// <summary>
    /// Adds an additional destination queue or topic for subscription prior to starting the consumer.
    /// </summary>
    /// <param name="destination">The destination queue or topic name to subscribe to.</param>
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public void AddDestination(string destination)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        lock (_destinationsLock)
        {
            if (!_subscribedDestinations.Contains(destination))
            {
                _subscribedDestinations.Add(destination);
            }
        }
    }

    /// <inheritdoc />
    /// <remarks>
    /// Subscribes to all registered destinations sequentially using the configured <see cref="MessageConsumerOptions.MaxConcurrency"/>
    /// and <see cref="MessageConsumerOptions.PrefetchCount"/> values (configurable via <c>ConfigureConsumer</c>).
    /// Fails closed with <see cref="InvalidOperationException"/> if the underlying transport fails to establish a subscription.
    /// </remarks>
    /// <exception cref="InvalidOperationException">The underlying transport returned a failure result while subscribing to a destination.</exception>
    public async ValueTask StartAsync(CancellationToken cancellationToken = default)
    {
        if (Interlocked.Exchange(ref _started, 1) == 1)
        {
            return;
        }

        string[] destinations;
        lock (_destinationsLock)
        {
            destinations = _subscribedDestinations.ToArray();
        }

        try
        {
            foreach (var destination in destinations)
            {
                var subOptions = new TransportSubscriptionOptions
                {
                    MaxConcurrency = _options.MaxConcurrency,
                    PrefetchCount = _options.PrefetchCount
                };

                var subResult = await _transport.SubscribeAsync(
                    destination,
                    OnRawMessageReceivedAsync,
                    subOptions,
                    cancellationToken).ConfigureAwait(false);

                if (subResult.IsFailure && !string.IsNullOrEmpty(subResult.Error.Code))
                {
                    throw new InvalidOperationException(
                        $"Failed to subscribe consumer to destination '{destination}': [{subResult.Error.Code}] {SecretRedactor.Sanitize(subResult.Error.Description)}");
                }

                MessagingLog.ConsumerSubscribed(_logger, destination);
            }
        }
        catch
        {
            Interlocked.Exchange(ref _started, 0);
            throw;
        }
    }

    /// <inheritdoc />
    public ValueTask StopReceivingAsync()
    {
        _isAcceptingMessages = false;
        MessagingLog.ConsumerStoppedAccepting(_logger);
        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public async ValueTask DrainInFlightMessagesAsync(CancellationToken cancellationToken = default)
    {
        MessagingLog.DrainingInFlight(_logger);
        Task drainTask;
        lock (_drainLock)
        {
            if (Volatile.Read(ref _inFlightCount) == 0)
            {
                MessagingLog.InFlightDrained(_logger);
                return;
            }

            if (_drainTcs is null || _drainTcs.Task.IsCompleted)
            {
                _drainTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            drainTask = _drainTcs.Task;
        }

        await drainTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        MessagingLog.InFlightDrained(_logger);
    }

    private string ResolveMetricMessageType(string? wireMessageType)
    {
        if (string.IsNullOrWhiteSpace(wireMessageType))
        {
            return MessagingDiagnostics.UnknownMessageTypeTag;
        }

        if (_dispatcher is IKnownMessageTypeRegistry registry)
        {
            return registry.IsKnownMessageType(wireMessageType)
                ? wireMessageType
                : MessagingDiagnostics.UnknownMessageTypeTag;
        }

        return wireMessageType;
    }

    private async ValueTask<TransportAckResult> OnRawMessageReceivedAsync(
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        CancellationToken cancellationToken)
    {
        MessagingDiagnostics.IncrementInFlight();
        Interlocked.Increment(ref _inFlightCount);
        try
        {
            if (!_isAcceptingMessages || Volatile.Read(ref _disposed))
            {
                // Reject and re-queue because host is shutting down
                return TransportAckResult.NackRequeue;
            }

            var metricMessageType = ResolveMetricMessageType(metadata.MessageType);
            MessagingDiagnostics.MessagesReceived.Add(1, MessagingDiagnostics.CreateMessageTypeTags(metricMessageType));

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _cts.Token);
            var effectiveCt = linkedCts.Token;

            using var scope = _scopeFactory.CreateScope();
            var result = await _dispatcher.DispatchAsync(
                metadata.MessageType,
                payload,
                metadata,
                scope.ServiceProvider,
                effectiveCt).ConfigureAwait(false);

            if (result.IsSuccess)
            {
                return TransportAckResult.Ack;
            }

            if (result.Error.Code == "Messaging.Cancelled" || cancellationToken.IsCancellationRequested || _cts.IsCancellationRequested)
            {
                MessagingLog.MessageProcessingCancelled(_logger, metadata.MessageType);
                return TransportAckResult.NackRequeue;
            }

            if (result.Error.Code is "Messaging.CircuitBreaker.Open" or "Messaging.Deduplication.InFlightConflict")
            {
                MessagingLog.TransientGuardDeferred(_logger, result.Error.Code, metadata.MessageId);
                return TransportAckResult.NackRequeue;
            }

            if (_logger.IsEnabled(LogLevel.Warning))
            {
                MessagingLog.MessageProcessingFailed(_logger, SecretRedactor.Sanitize(result.Error.Description));
            }

            var dlq = scope.ServiceProvider.GetService<IDeadLetterQueue>();
            if (dlq is not null && (_options.ShouldDeadLetter is null || _options.ShouldDeadLetter(result.Error)))
            {
                var reason = new DeadLetterReason(
                    ReasonCode: result.Error.Code,
                    Description: SecretRedactor.Sanitize(result.Error.Description),
                    OccurredAtUtc: DateTimeOffset.UtcNow);

                try
                {
                    var dlqResult = await dlq.ForwardRawToDeadLetterAsync(payload, reason, metadata, effectiveCt).ConfigureAwait(false);
                    if (dlqResult.IsFailure)
                    {
                        if (_logger.IsEnabled(LogLevel.Error))
                        {
                            MessagingLog.DeadLetterForwardFailed(
                                _logger,
                                metadata.MessageId,
                                dlqResult.Error.Code,
                                SecretRedactor.Sanitize(dlqResult.Error.Description));
                        }
                        return TransportAckResult.NackRequeue;
                    }

                    MessagingDiagnostics.MessagesDeadLettered.Add(1, MessagingDiagnostics.CreateMessageTypeTags(metricMessageType));
                    return _options.CustomDeadLetterAckResult;
                }
                catch (Exception dlqEx)
                {
                    MessagingLog.DeadLetterForwardException(_logger, dlqEx, metadata.MessageId);
                    return TransportAckResult.NackRequeue;
                }
            }

            var fallbackAck = (_options.NonRetryableFailureAckResult.HasValue &&
                               result.Error.Type is ErrorType.Validation or ErrorType.NotFound)
                ? _options.NonRetryableFailureAckResult.Value
                : _options.UnhandledFailureAckResult;

            if (fallbackAck == TransportAckResult.Ack)
            {
                MessagingLog.NoDlqAckFallback(_logger, metadata.MessageId, metadata.MessageType);
            }
            else if (fallbackAck == TransportAckResult.NackRequeue)
            {
                MessagingLog.NoDlqNackRequeueFallback(_logger, metadata.MessageId, metadata.MessageType);
            }

            return fallbackAck;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested || _cts.IsCancellationRequested)
        {
            MessagingLog.MessageProcessingCancelled(_logger, metadata.MessageType);
            return TransportAckResult.NackRequeue;
        }
        catch (ObjectDisposedException) when (Volatile.Read(ref _disposed))
        {
            MessagingLog.MessageProcessingCancelled(_logger, metadata.MessageType);
            return TransportAckResult.NackRequeue;
        }
        catch (Exception ex)
        {
            MessagingLog.UnhandledDispatchException(_logger, ex, metadata.MessageType);
            return TransportAckResult.NackRequeue;
        }
        finally
        {
            MessagingDiagnostics.DecrementInFlight();
            if (Interlocked.Decrement(ref _inFlightCount) == 0)
            {
                lock (_drainLock)
                {
                    _drainTcs?.TrySetResult();
                    _drainTcs = null;
                }
            }
        }
    }

    /// <summary>
    /// Releases the resources used by this instance.
    /// </summary>
    /// <remarks>Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.</remarks>
    public void Dispose()
    {
        if (Volatile.Read(ref _disposed))
        {
            return;
        }

        Volatile.Write(ref _disposed, true);
        _isAcceptingMessages = false;
        _cts.Cancel();
        _cts.Dispose();
    }

    /// <summary>
    /// Asynchronously releases the resources used by this instance.
    /// </summary>
    /// <remarks>Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.</remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) disposal operation.</returns>
    public async ValueTask DisposeAsync()
    {
        if (Volatile.Read(ref _disposed))
        {
            return;
        }

        Volatile.Write(ref _disposed, true);
        _isAcceptingMessages = false;
        await _cts.CancelAsync().ConfigureAwait(false);
        _cts.Dispose();
    }
}
