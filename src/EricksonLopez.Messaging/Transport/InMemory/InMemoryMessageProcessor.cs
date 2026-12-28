// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Transport.InMemory;

/// <summary>
/// Executes subscription message handlers and manages livelock-safe and deadlock-safe requeue policies.
/// </summary>
internal sealed class InMemoryMessageProcessor
{
    private readonly ILogger _logger;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxDeliveryAttempts;

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryMessageProcessor"/> class.
    /// </summary>
    public InMemoryMessageProcessor(ILogger logger, TimeProvider? timeProvider = null, int maxDeliveryAttempts = 0)
    {
        _logger = logger;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _maxDeliveryAttempts = maxDeliveryAttempts;
    }

    /// <summary>
    /// Invokes the message handler and coordinates requeuing when <see cref="TransportAckResult.NackRequeue"/> is returned.
    /// </summary>
    public async Task ProcessMessageAsync(
        Channel<InMemoryMessageTransport.InMemoryPacket> channel,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        InMemoryMessageTransport.InMemoryPacket packet,
        CancellationToken loopCt)
    {
        try
        {
            var ackResult = await messageHandler(packet.Payload, packet.Metadata, loopCt).ConfigureAwait(false);
            if (ackResult == TransportAckResult.NackRequeue)
            {
                await Task.Delay(TimeSpan.FromMilliseconds(100), _timeProvider, loopCt).ConfigureAwait(false);

                int currentDeliveryCount = 1;
                if (packet.Metadata.Headers != null &&
                    (packet.Metadata.Headers.TryGetValue("delivery-count", out var countStr) ||
                     packet.Metadata.Headers.TryGetValue("x-delivery-count", out countStr)) &&
                    int.TryParse(countStr, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedCount))
                {
                    currentDeliveryCount = parsedCount;
                }

                int nextDeliveryCount = currentDeliveryCount + 1;
                if (_maxDeliveryAttempts > 0 && nextDeliveryCount > _maxDeliveryAttempts)
                {
                    MessagingLog.InMemoryMaxDeliveryAttemptsExceeded(_logger, packet.Metadata.MessageId, _maxDeliveryAttempts);
                    return;
                }

                var newHeaders = packet.Metadata.Headers != null
                    ? new Dictionary<string, string>(packet.Metadata.Headers, StringComparer.OrdinalIgnoreCase)
                    : new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

                var formattedCount = nextDeliveryCount.ToString(CultureInfo.InvariantCulture);
                newHeaders["delivery-count"] = formattedCount;
                newHeaders["x-delivery-count"] = formattedCount;

                var requeuedMetadata = packet.Metadata with { Headers = newHeaders };
                var requeuedPacket = new InMemoryMessageTransport.InMemoryPacket(packet.Payload, requeuedMetadata);

                // Fast path: write synchronously if channel has free buffer capacity.
                // Slow path (bounded channel full): enqueue asynchronously so the single partition reader loop
                // never self-deadlocks waiting for capacity on the channel it is responsible for draining (CP-14).
                if (!channel.Writer.TryWrite(requeuedPacket))
                {
                    _ = EnqueueWhenCapacityAvailableAsync(channel.Writer, requeuedPacket, loopCt);
                }
            }
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            MessagingLog.InMemoryProcessingError(_logger, ex, packet.Metadata.MessageId);
        }
    }

    private async Task EnqueueWhenCapacityAvailableAsync(
        ChannelWriter<InMemoryMessageTransport.InMemoryPacket> writer,
        InMemoryMessageTransport.InMemoryPacket packet,
        CancellationToken loopCt)
    {
        try
        {
            await writer.WriteAsync(packet, loopCt).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Transport loop shutting down.
        }
        catch (ChannelClosedException)
        {
            // Channel completed during shutdown.
        }
        catch (Exception ex)
        {
            MessagingLog.InMemoryAsyncRequeueError(_logger, ex, packet.Metadata.MessageId);
        }
    }
}
