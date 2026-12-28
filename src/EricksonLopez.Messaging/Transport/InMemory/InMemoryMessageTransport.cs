// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Transport.InMemory;

using EricksonLopez.Result;

/// <summary>
/// Provides an in-memory message transport backed by channels for local development and integration testing.
/// Segregates routing, deferred delivery, and message processing into cohesive SRP components.
/// </summary>
public sealed class InMemoryMessageTransport : IDeferableMessageTransport, IBatchMessageTransport, ITransportReadinessCheck, IDisposable
{
    private readonly InMemoryTransportOptions _options;
    private readonly ILogger<InMemoryMessageTransport> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly ConcurrentDictionary<string, List<SubscriptionEntry>> _subscriptions = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _transportCts = new();
    private long _roundRobinCounter = -1;
    private bool _disposed;

    private readonly InMemoryDeferredDeliveryCoordinator _deferredDeliveryCoordinator;
    private readonly InMemoryMessageProcessor _messageProcessor;

    internal readonly record struct InMemoryPacket(
        ReadOnlyMemory<byte> Payload,
        TransportMessageMetadata Metadata);

    private sealed class SubscriptionEntry
    {
        public Channel<InMemoryPacket>[] Channels { get; }
        public CancellationTokenSource LoopCts { get; } = new();

        public SubscriptionEntry(Channel<InMemoryPacket>[] channels)
        {
            Channels = channels;
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryMessageTransport"/> class with the specified options, logger, and time provider.
    /// </summary>
    /// <param name="options">The transport configuration options.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    /// <param name="timeProvider">The time provider for time-based operations, if specified.</param>
    public InMemoryMessageTransport(
        IOptions<InMemoryTransportOptions>? options = null,
        ILogger<InMemoryMessageTransport>? logger = null,
        TimeProvider? timeProvider = null)
    {
        _options = options?.Value ?? new InMemoryTransportOptions();
        _logger = logger ?? NullLogger<InMemoryMessageTransport>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;

        _deferredDeliveryCoordinator = new InMemoryDeferredDeliveryCoordinator(_timeProvider, _logger, PublishRawAsync);
        _messageProcessor = new InMemoryMessageProcessor(_logger, _timeProvider, _options.MaxDeliveryAttempts);
    }

    /// <summary>
    /// Internal test hook to inject deterministic hash codes for partition key edge case verification.
    /// Thread-static ensures zero cross-thread pollution during concurrent test execution.
    /// </summary>
    internal static Func<string, int>? HashCodeProviderForTesting
    {
        get => InMemoryPartitionRouter.HashCodeProviderForTesting;
        set => InMemoryPartitionRouter.HashCodeProviderForTesting = value;
    }

    /// <inheritdoc />
    public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default)
    {
        if (Volatile.Read(ref _disposed))
        {
            return ValueTask.FromResult(HealthCheckResult.Unhealthy("In-memory message transport has been disposed."));
        }

        return ValueTask.FromResult(HealthCheckResult.Healthy("In-memory message transport is active and ready."));
    }

    internal int GetPartitionIndex(string? partitionKey, int partitionCount) =>
        InMemoryPartitionRouter.GetPartitionIndex(ref _roundRobinCounter, partitionKey, partitionCount);

    private Task ExecuteDeferredDeliveryAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        TimeSpan delay,
        CancellationToken cancellationToken) =>
        _deferredDeliveryCoordinator.ExecuteDeferredDeliveryAsync(destination, payload, metadata, delay, cancellationToken);

    private Task ProcessMessageAsync(
        Channel<InMemoryPacket> channel,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        InMemoryPacket packet,
        CancellationToken loopCt) =>
        _messageProcessor.ProcessMessageAsync(channel, messageHandler, packet, loopCt);

    private static TransportMessageMetadata SnapshotMetadata(TransportMessageMetadata metadata) =>
        metadata with { Headers = ReservedMessageHeaders.SanitizeAndSnapshot(metadata.Headers) };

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
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        if (!_subscriptions.TryGetValue(destination, out var entries) || entries.Count == 0)
        {
            MessagingLog.NoSubscribersForMessage(_logger, destination, metadata.MessageId);
            return Result.Success();
        }

        var safeMetadata = SnapshotMetadata(metadata);
        var packet = new InMemoryPacket(payload, safeMetadata);

        SubscriptionEntry[] entriesSnapshot;
        lock (entries)
        {
            entriesSnapshot = entries.ToArray();
        }

        foreach (var entry in entriesSnapshot)
        {
            var channel = entry.Channels[GetPartitionIndex(safeMetadata.PartitionKey, entry.Channels.Length)];
            if (!channel.Writer.TryWrite(packet))
            {
                await channel.Writer.WriteAsync(packet, cancellationToken).ConfigureAwait(false);
            }
        }

        return Result.Success();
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
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(batch);

        if (batch.Count == 0)
        {
            return Result.Success();
        }

        if (!_subscriptions.TryGetValue(destination, out var entries) || entries.Count == 0)
        {
            MessagingLog.NoSubscribersForBatch(_logger, destination, batch.Count);
            return Result.Success();
        }

        SubscriptionEntry[] entriesSnapshot;
        lock (entries)
        {
            entriesSnapshot = entries.ToArray();
        }

        foreach (var (payload, metadata) in batch)
        {
            ArgumentNullException.ThrowIfNull(metadata);
            var safeMetadata = SnapshotMetadata(metadata);
            var packet = new InMemoryPacket(payload, safeMetadata);
            foreach (var entry in entriesSnapshot)
            {
                var channel = entry.Channels[GetPartitionIndex(safeMetadata.PartitionKey, entry.Channels.Length)];
                if (!channel.Writer.TryWrite(packet))
                {
                    await channel.Writer.WriteAsync(packet, cancellationToken).ConfigureAwait(false);
                }
            }
        }

        return Result.Success();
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
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(metadata);

        var safeMetadata = SnapshotMetadata(metadata);
        if (delay <= TimeSpan.Zero)
        {
            return await PublishRawAsync(destination, payload, safeMetadata, cancellationToken).ConfigureAwait(false);
        }

        var transportToken = _transportCts.Token;
        _ = Task.Run(async () =>
        {
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, transportToken);
            await ExecuteDeferredDeliveryAsync(destination, payload, safeMetadata, delay, linked.Token).ConfigureAwait(false);
        }, CancellationToken.None);

        return Result.Success();
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="destination"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="messageHandler"/> is <see langword="null"/>.</exception>
    /// <exception cref="ObjectDisposedException">The transport has been disposed.</exception>
    public ValueTask<Result> SubscribeAsync(
        string destination,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        TransportSubscriptionOptions options,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed), this);
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        ArgumentNullException.ThrowIfNull(messageHandler);
        ArgumentNullException.ThrowIfNull(options);

        var channelOptions = new BoundedChannelOptions(_options.ChannelCapacity)
        {
            FullMode = _options.FullMode
        };

        var partitions = Math.Max(1, options.MaxConcurrency);
        var channels = new Channel<InMemoryPacket>[partitions];
        for (int i = 0; i < partitions; i++)
        {
            channels[i] = Channel.CreateBounded<InMemoryPacket>(channelOptions);
        }

        var entry = new SubscriptionEntry(channels);

        var list = _subscriptions.GetOrAdd(destination, _ => new List<SubscriptionEntry>());
        lock (list)
        {
            list.Add(entry);
        }

        for (int i = 0; i < partitions; i++)
        {
            var channel = channels[i];
            _ = Task.Run(() => RunSubscriptionLoopAsync(channel, messageHandler, entry.LoopCts.Token), CancellationToken.None);
        }

        return ValueTask.FromResult(Result.Success());
    }

    private async Task RunSubscriptionLoopAsync(
        Channel<InMemoryPacket> channel,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        CancellationToken loopCt)
    {
        var reader = channel.Reader;

        while (!loopCt.IsCancellationRequested)
        {
            InMemoryPacket packet;
            try
            {
                packet = await reader.ReadAsync(loopCt).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
            catch (Exception)
            {
                break;
            }

            await ProcessMessageAsync(channel, messageHandler, packet, loopCt).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Asynchronously releases the resources used by this instance.
    /// </summary>
    /// <remarks>Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.</remarks>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) disposal operation.</returns>
    public ValueTask DisposeAsync()
    {
        DisposeCore();
        return ValueTask.CompletedTask;
    }

    /// <summary>
    /// Releases the resources used by this instance.
    /// </summary>
    /// <remarks>Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.</remarks>
    public void Dispose()
    {
        DisposeCore();
    }

    private void DisposeCore()
    {
        if (Volatile.Read(ref _disposed))
        {
            return;
        }

        Volatile.Write(ref _disposed, true);

        try
        {
            _transportCts.Cancel();
            _transportCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        foreach (var list in _subscriptions.Values)
        {
            lock (list)
            {
                foreach (var entry in list)
                {
                    foreach (var channel in entry.Channels)
                    {
                        channel.Writer.TryComplete();
                    }

                    try
                    {
                        entry.LoopCts.Cancel();
                        entry.LoopCts.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }

                list.Clear();
            }
        }

        _subscriptions.Clear();
    }
}
