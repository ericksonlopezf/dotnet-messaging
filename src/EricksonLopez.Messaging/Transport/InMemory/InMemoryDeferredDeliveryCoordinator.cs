// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Transport.InMemory;

using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

/// <summary>
/// Coordinates asynchronous delayed delivery of deferred messages.
/// </summary>
internal sealed class InMemoryDeferredDeliveryCoordinator
{
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly Func<string, ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<Result>> _publishFunc;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryDeferredDeliveryCoordinator"/> class.
    /// </summary>
    public InMemoryDeferredDeliveryCoordinator(
        TimeProvider timeProvider,
        ILogger logger,
        Func<string, ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<Result>> publishFunc)
    {
        _timeProvider = timeProvider;
        _logger = logger;
        _publishFunc = publishFunc;
    }

    /// <summary>
    /// Executes the delayed delivery of a message after awaiting the specified delay duration.
    /// </summary>
    public async Task ExecuteDeferredDeliveryAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        TimeSpan delay,
        CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
            await _publishFunc(destination, payload, metadata, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            MessagingLog.DeferredDeliveryError(_logger, ex, metadata.MessageId, destination);
        }
    }
}
