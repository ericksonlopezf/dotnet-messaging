// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Contracts;


/// <summary>
/// Defines a message consumer lifecycle manager responsible for subscription, ingestion, and graceful shutdown.
/// </summary>
public interface IMessageConsumer
{
    /// <summary>
    /// Starts consuming messages from configured transport channels.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the startup operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) startup operation.</returns>
    ValueTask StartAsync(CancellationToken cancellationToken = default);

    /// <summary>
    /// Stops accepting new messages from the underlying transport during application shutdown.
    /// </summary>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) stop operation.</returns>
    ValueTask StopReceivingAsync();

    /// <summary>
    /// Drains in-flight messages currently processing in handler pipelines.
    /// </summary>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the drain operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) drain operation.</returns>
    ValueTask DrainInFlightMessagesAsync(CancellationToken cancellationToken = default);
}



