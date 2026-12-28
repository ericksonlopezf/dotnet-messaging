// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace EricksonLopez.Messaging.Testing;

/// <summary>
/// Provides an in-memory transport harness that records published and consumed messages in FIFO order for unit and integration testing assertions.
/// </summary>
/// <remarks>
/// <para>
/// The harness records all messages passed to <see cref="PublishRawAsync"/> in <see cref="PublishedMessages"/>.
/// It supports both publish-then-subscribe replay (delivering buffered messages upon <see cref="SubscribeAsync"/>)
/// and subscribe-then-publish live delivery (delivering subsequent messages directly to active subscribers).
/// </para>
/// </remarks>
public sealed class InMemoryTestHarness : IMessageTransport, IBatchMessageTransport, ITransportReadinessCheck
{
    private readonly ConcurrentQueue<PublishedMessage> _publishedMessages = new();
    private readonly ConcurrentQueue<ConsumedMessage> _consumedMessages = new();
    private readonly ConcurrentDictionary<string, List<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>> _liveSubscribers = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, HashSet<string>> _deliveredPerDestination = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> _waiters = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> _consumedWaiters = new(StringComparer.Ordinal);
    private readonly Lock _syncLock = new();
    private bool _disposed;

    /// <summary>
    /// Gets the snapshot of all messages published through this test harness.
    /// </summary>
    public PublishedMessageList PublishedMessages => new(_publishedMessages);

    /// <summary>
    /// Gets the snapshot of all messages delivered to subscription handlers through this test harness.
    /// </summary>
    public ConsumedMessageList ConsumedMessages => new(_consumedMessages);

    /// <inheritdoc />
    public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        return ValueTask.FromResult(Volatile.Read(ref _disposed)
            ? HealthCheckResult.Unhealthy("InMemoryTestHarness has been disposed.")
            : HealthCheckResult.Healthy("InMemoryTestHarness is ready."));
    }

    /// <inheritdoc />
    public async ValueTask<global::EricksonLopez.Result.Result> PublishRawAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        var published = new PublishedMessage(destination, payload, metadata);
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>[] activeHandlers;

        lock (_syncLock)
        {
            _publishedMessages.Enqueue(published);
            if (_liveSubscribers.TryGetValue(destination, out var handlers) && handlers.Count > 0)
            {
                activeHandlers = handlers.ToArray();
                MarkDeliveredUnderLock(destination, metadata.MessageId);
            }
            else
            {
                activeHandlers = Array.Empty<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>();
            }
        }

        SignalWaiters(_waiters, metadata.MessageType);

        foreach (var handler in activeHandlers)
        {
            var ackResult = await handler(payload, metadata, cancellationToken).ConfigureAwait(false);
            RecordConsumed(destination, payload, metadata, ackResult);
        }

        return global::EricksonLopez.Result.Result.Success();
    }

    /// <inheritdoc />
    public async ValueTask<global::EricksonLopez.Result.Result> PublishBatchRawAsync(
        string destination,
        IReadOnlyList<(ReadOnlyMemory<byte> Payload, TransportMessageMetadata Metadata)> batch,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(batch);

        foreach (var (payload, metadata) in batch)
        {
            await PublishRawAsync(destination, payload, metadata, cancellationToken).ConfigureAwait(false);
        }

        return global::EricksonLopez.Result.Result.Success();
    }

    /// <inheritdoc />
    public async ValueTask<global::EricksonLopez.Result.Result> SubscribeAsync(
        string destination,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        TransportSubscriptionOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(destination);
        ArgumentNullException.ThrowIfNull(messageHandler);
        ArgumentNullException.ThrowIfNull(options);

        PublishedMessage[] pending;
        lock (_syncLock)
        {
            var list = _liveSubscribers.GetOrAdd(destination, _ => new List<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>());
            list.Add(messageHandler);

            var deliveredIds = _deliveredPerDestination.GetOrAdd(destination, _ => new HashSet<string>(StringComparer.Ordinal));
            pending = _publishedMessages
                .Where(m => m.Destination.Equals(destination, StringComparison.Ordinal) &&
                            (string.IsNullOrEmpty(m.Metadata.MessageId) || deliveredIds.Add(m.Metadata.MessageId)))
                .ToArray();
        }

        foreach (var msg in pending)
        {
            var ackResult = await messageHandler(msg.Payload, msg.Metadata, cancellationToken).ConfigureAwait(false);
            RecordConsumed(destination, msg.Payload, msg.Metadata, ackResult);
        }

        return global::EricksonLopez.Result.Result.Success();
    }

    private void MarkDeliveredUnderLock(string destination, string? messageId)
    {
        if (!string.IsNullOrEmpty(messageId))
        {
            var set = _deliveredPerDestination.GetOrAdd(destination, _ => new HashSet<string>(StringComparer.Ordinal));
            set.Add(messageId);
        }
    }

    private void RecordConsumed(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        TransportAckResult ackResult)
    {
        var consumed = new ConsumedMessage(
            Destination: destination,
            Payload: payload,
            Metadata: metadata,
            Succeeded: ackResult == TransportAckResult.Ack);
        _consumedMessages.Enqueue(consumed);
        SignalWaiters(_consumedWaiters, metadata.MessageType);
    }

    private static void SignalWaiters(
        ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> waitersDict,
        string messageType)
    {
        if (!waitersDict.TryGetValue(messageType, out var list))
        {
            return;
        }

        TaskCompletionSource<bool>[] snapshot;
        lock (list)
        {
            snapshot = list.ToArray();
            list.Clear();
        }

        foreach (var tcs in snapshot)
        {
            tcs.TrySetResult(true);
        }
    }

    /// <summary>
    /// Waits asynchronously until at least one message of the specified type has been published or the timeout expires.
    /// </summary>
    /// <param name="messageType">The message type identifier to wait for.</param>
    /// <param name="timeout">The maximum duration to wait before timing out.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) wait operation.
    /// The result contains <see langword="true"/> if the message was published within the timeout; otherwise, <see langword="false"/>.
    /// </returns>
    public ValueTask<bool> WaitUntilPublishedAsync(
        string messageType,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        return WaitForConditionAsync(_waiters, () => PublishedMessages.Contains(messageType), messageType, timeout, cancellationToken);
    }

    /// <summary>
    /// Waits asynchronously until at least one message of the specified type has been consumed by a subscription
    /// handler or the timeout expires.
    /// </summary>
    /// <param name="messageType">The message type identifier to wait for.</param>
    /// <param name="timeout">The maximum duration to wait before timing out.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) wait operation.
    /// The result contains <see langword="true"/> if the message was consumed within the timeout; otherwise, <see langword="false"/>.
    /// </returns>
    public ValueTask<bool> WaitUntilConsumedAsync(
        string messageType,
        TimeSpan timeout,
        CancellationToken cancellationToken = default)
    {
        return WaitForConditionAsync(_consumedWaiters, () => ConsumedMessages.Contains(messageType), messageType, timeout, cancellationToken);
    }

    private static async ValueTask<bool> WaitForConditionAsync(
        ConcurrentDictionary<string, List<TaskCompletionSource<bool>>> waitersDict,
        Func<bool> predicate,
        string messageType,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        if (predicate())
        {
            return true;
        }

        var tcs = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var list = waitersDict.GetOrAdd(messageType, _ => new List<TaskCompletionSource<bool>>());
        lock (list)
        {
            if (predicate())
            {
                return true;
            }

            list.Add(tcs);
        }

        using var cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        cts.CancelAfter(timeout);

        try
        {
            using (cts.Token.Register(() => tcs.TrySetResult(false)))
            {
                return await tcs.Task.ConfigureAwait(false);
            }
        }
        finally
        {
            lock (list)
            {
                list.Remove(tcs);
            }
        }
    }

    /// <summary>
    /// Asynchronously marks the test harness as disposed.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent.
    /// </remarks>
    /// <returns>A <see cref="ValueTask"/> representing the completed disposal operation.</returns>
    public ValueTask DisposeAsync()
    {
        Volatile.Write(ref _disposed, true);
        return default;
    }
}
