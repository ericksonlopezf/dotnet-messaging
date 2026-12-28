// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Hosting;

using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

/// <summary>
/// Provides a hosted service managing the background lifecycle, startup, and graceful shutdown of an <see cref="IMessageConsumer"/>.
/// </summary>
public sealed class MessagingConsumerHostedService : BackgroundService
{
    private readonly IMessageConsumer _consumer;
    private readonly ILogger<MessagingConsumerHostedService> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingConsumerHostedService"/> class with the specified consumer and logger.
    /// </summary>
    /// <param name="consumer">The message consumer lifecycle manager.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    /// <exception cref="ArgumentNullException"><paramref name="consumer"/> is <see langword="null"/>.</exception>
    public MessagingConsumerHostedService(
        IMessageConsumer consumer,
        ILogger<MessagingConsumerHostedService>? logger = null)
    {
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _logger = logger ?? NullLogger<MessagingConsumerHostedService>.Instance;
    }

    /// <summary>
    /// Starts the underlying message consumer and keeps the hosted service running until shutdown is requested.
    /// </summary>
    /// <param name="stoppingToken">Triggered when host shutdown is initiated.</param>
    /// <returns>A <see cref="Task"/> that represents the long-running background execution.</returns>
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        MessagingLog.HostedServiceStarting(_logger);
        await _consumer.StartAsync(stoppingToken).ConfigureAwait(false);

        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var registration = stoppingToken.Register(() => tcs.TrySetResult());
        await tcs.Task.ConfigureAwait(false);
    }

    /// <summary>
    /// Triggered when the application host is performing a graceful shutdown.
    /// </summary>
    /// <param name="cancellationToken">Indicates that the shutdown process should no longer be graceful.</param>
    /// <returns>A <see cref="Task"/> that represents the asynchronous stop operation.</returns>
    /// <remarks>
    /// Executes a graceful shutdown sequence: stops accepting new messages via
    /// <see cref="IMessageConsumer.StopReceivingAsync"/>, drains all in-flight messages
    /// via <see cref="IMessageConsumer.DrainInFlightMessagesAsync"/>, then delegates
    /// to the base <see cref="BackgroundService.StopAsync"/> implementation.
    /// </remarks>
    public override async Task StopAsync(CancellationToken cancellationToken)
    {
        MessagingLog.HostedServiceStopping(_logger);
        await _consumer.StopReceivingAsync().ConfigureAwait(false);
        await _consumer.DrainInFlightMessagesAsync(cancellationToken).ConfigureAwait(false);
        await base.StopAsync(cancellationToken).ConfigureAwait(false);
    }
}



