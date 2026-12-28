// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Provides a high-performance in-memory, thread-safe implementation of <see cref="IMessageIdempotencyLifecycleStore"/>
/// and <see cref="IMessageDeduplicationStore"/> with tenant/handler key isolation, bounded capacity, and Least Recently Used (LRU) eviction.
/// </summary>
public sealed class InMemoryMessageDeduplicationStore : IMessageIdempotencyLifecycleStore, IDisposable
{
    /// <summary>
    /// Specifies the default maximum number of entries (100,000) retained in memory before LRU eviction occurs.
    /// </summary>
    public const int DefaultMaxCapacity = 100_000;

    private readonly record struct ClaimMeta(Guid OwnerToken, bool IsCompleted);

    private readonly ConcurrentDictionary<string, DateTimeOffset> _entries = new(StringComparer.Ordinal);
    private readonly Dictionary<string, LinkedListNode<string>> _lruNodes = new(StringComparer.Ordinal);
    private readonly Dictionary<string, ClaimMeta> _claimMeta = new(StringComparer.Ordinal);
    private readonly LinkedList<string> _lruList = new();
    private readonly Lock _lruLock = new();
    private readonly Timer _cleanupTimer;
    private readonly TimeProvider _timeProvider;
    private readonly int _maxCapacity;
    private bool _disposed;

    /// <summary>
    /// Gets the maximum capacity of the in-memory store before LRU eviction occurs.
    /// </summary>
    public int MaxCapacity => _maxCapacity;

    /// <summary>
    /// Gets the number of entries currently stored.
    /// </summary>
    public int Count
    {
        get
        {
            lock (_lruLock)
            {
                return _entries.Count;
            }
        }
    }

    /// <summary>
    /// Initializes a new instance with default capacity (100,000) and system time provider.
    /// </summary>
    public InMemoryMessageDeduplicationStore()
        : this(DefaultMaxCapacity, TimeProvider.System)
    {
    }

    /// <summary>
    /// Initializes a new instance with custom maximum capacity.
    /// </summary>
    /// <param name="maxCapacity">The maximum capacity before LRU eviction occurs.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCapacity"/> is less than or equal to zero.</exception>
    public InMemoryMessageDeduplicationStore(int maxCapacity)
        : this(maxCapacity, TimeProvider.System)
    {
    }

    /// <summary>
    /// Creates an in-memory deduplication store bounded by <see cref="DefaultMaxCapacity"/> and using <paramref name="timeProvider"/> (or <see cref="TimeProvider.System"/> when <see langword="null"/>).
    /// </summary>
    /// <param name="timeProvider">Clock used for TTL expiration and background sweep scheduling; defaults to <see cref="TimeProvider.System"/>.</param>
    public InMemoryMessageDeduplicationStore(TimeProvider? timeProvider)
        : this(DefaultMaxCapacity, timeProvider)
    {
    }

    /// <summary>
    /// Creates an in-memory deduplication store configured from DI <paramref name="options"/>, falling back to <see cref="DefaultMaxCapacity"/> when omitted.
    /// </summary>
    /// <param name="options">Optional deduplication configuration; defaults to <see cref="DefaultMaxCapacity"/> entries when <see langword="null"/>.</param>
    /// <param name="timeProvider">Optional clock used for TTL expiration; defaults to <see cref="TimeProvider.System"/>.</param>
    public InMemoryMessageDeduplicationStore(
        IOptions<MessageDeduplicationOptions>? options,
        TimeProvider? timeProvider = null)
        : this(options?.Value?.MaxCapacity ?? DefaultMaxCapacity, timeProvider)
    {
    }

    /// <summary>
    /// Creates an in-memory deduplication store with explicit <paramref name="maxCapacity"/> LRU ceiling and <paramref name="timeProvider"/>.
    /// </summary>
    /// <param name="maxCapacity">Positive maximum entry count enforced before LRU eviction.</param>
    /// <param name="timeProvider">Optional clock used for TTL expiration; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxCapacity"/> is less than or equal to zero.</exception>
    public InMemoryMessageDeduplicationStore(int maxCapacity, TimeProvider? timeProvider)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCapacity);
        _maxCapacity = maxCapacity;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _cleanupTimer = new Timer(CleanupExpiredEntries, null, TimeSpan.FromMinutes(1), TimeSpan.FromMinutes(5));
    }

    private static string BuildCompositeKey(string messageId, string? tenantId = null, string? handlerScope = null) =>
        $"{tenantId}\u001F{handlerScope}\u001F{messageId}";

    internal void CleanupExpiredEntries(object? state)
    {
        var now = _timeProvider.GetUtcNow();
        lock (_lruLock)
        {
            if (_disposed)
            {
                return;
            }

            foreach (var kvp in _entries)
            {
                if (kvp.Value <= now)
                {
                    RemoveEntryUnderLock(kvp.Key);
                }
            }
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public ValueTask<bool> TryAcquireAsync(string messageId, TimeSpan expiration, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var claim = AcquireCore(BuildCompositeKey(messageId), expiration);
        return ValueTask.FromResult(claim.Outcome == DeduplicationClaimOutcome.Acquired);
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public ValueTask<DeduplicationClaim> TryAcquireClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var compositeKey = BuildCompositeKey(messageId, tenantId, handlerScope);
        return ValueTask.FromResult(AcquireCore(compositeKey, leaseDuration));
    }

    private DeduplicationClaim AcquireCore(string key, TimeSpan expiration)
    {
        var now = _timeProvider.GetUtcNow();
        var expiresAt = now.Add(expiration);

        lock (_lruLock)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);

            if (_entries.TryGetValue(key, out var existingExpiry))
            {
                if (existingExpiry > now)
                {
                    TouchLruNodeUnderLock(key);
                    var isCompleted = _claimMeta.TryGetValue(key, out var meta) && meta.IsCompleted;
                    var outcome = isCompleted
                        ? DeduplicationClaimOutcome.CompletedDuplicate
                        : DeduplicationClaimOutcome.InFlightConflict;
                    return new DeduplicationClaim(outcome);
                }

                // Expired entry: reclaim atomically under lock
                var ownerToken = Guid.CreateVersion7();
                _entries[key] = expiresAt;
                _claimMeta[key] = new ClaimMeta(ownerToken, IsCompleted: false);
                TouchLruNodeUnderLock(key);
                return new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, ownerToken, 1);
            }

            EnsureCapacityUnderLock();

            var newOwner = Guid.CreateVersion7();
            _entries[key] = expiresAt;
            _claimMeta[key] = new ClaimMeta(newOwner, IsCompleted: false);
            var newNode = _lruList.AddLast(key);
            _lruNodes[key] = newNode;

            return new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, newOwner, 1);
        }
    }

    /// <inheritdoc />
    public ValueTask CompleteClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        var compositeKey = BuildCompositeKey(messageId, tenantId, handlerScope);

        lock (_lruLock)
        {
            if (_disposed)
            {
                return ValueTask.CompletedTask;
            }

            if (_claimMeta.TryGetValue(compositeKey, out var meta) &&
                (claim.OwnerToken == Guid.Empty || meta.OwnerToken == claim.OwnerToken))
            {
                _claimMeta[compositeKey] = meta with { IsCompleted = true };
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    public ValueTask ReleaseClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        var compositeKey = BuildCompositeKey(messageId, tenantId, handlerScope);

        lock (_lruLock)
        {
            if (_disposed)
            {
                return ValueTask.CompletedTask;
            }

            if (!_claimMeta.TryGetValue(compositeKey, out var meta) ||
                claim.OwnerToken == Guid.Empty ||
                meta.OwnerToken == claim.OwnerToken)
            {
                RemoveEntryUnderLock(compositeKey);
            }
        }

        return ValueTask.CompletedTask;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public ValueTask ReleaseAsync(string messageId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        lock (_lruLock)
        {
            if (!_disposed)
            {
                RemoveEntryUnderLock(BuildCompositeKey(messageId));
            }
        }

        return ValueTask.CompletedTask;
    }

    private void TouchLruNodeUnderLock(string key)
    {
        if (_lruNodes.TryGetValue(key, out var existingNode))
        {
            _lruList.Remove(existingNode);
            _lruList.AddLast(existingNode);
        }
    }

    private void EnsureCapacityUnderLock()
    {
        while (_entries.Count >= _maxCapacity && _lruList.First is not null)
        {
            var oldestKey = _lruList.First.Value;
            RemoveEntryUnderLock(oldestKey);
        }
    }

    private void RemoveEntryUnderLock(string key)
    {
        _entries.TryRemove(key, out _);
        _claimMeta.Remove(key);
        if (_lruNodes.Remove(key, out var node))
        {
            _lruList.Remove(node);
        }
    }

    /// <summary>
    /// Releases the resources used by this instance.
    /// </summary>
    /// <remarks>Calling this method multiple times is safe and idempotent; subsequent calls after disposal complete immediately.</remarks>
    public void Dispose()
    {
        _cleanupTimer.Dispose();
        lock (_lruLock)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _entries.Clear();
            _claimMeta.Clear();
            _lruList.Clear();
            _lruNodes.Clear();
        }
    }
}
