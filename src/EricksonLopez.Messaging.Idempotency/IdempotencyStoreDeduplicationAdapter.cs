// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Idempotency;

/// <summary>
/// Adapts an <see cref="IIdempotencyStore"/> to provide distributed message deduplication
/// conforming to <see cref="IMessageIdempotencyLifecycleStore"/> and <see cref="IMessageDeduplicationStore"/>.
/// </summary>
public sealed class IdempotencyStoreDeduplicationAdapter : IMessageIdempotencyLifecycleStore, IDisposable
{
    private const int MaxKeyLength = 128;
    private static readonly IReadOnlyDictionary<string, string[]> EmptyCompletionHeaders = FrozenDictionary<string, string[]>.Empty;

    private readonly IIdempotencyStore _store;
    private readonly MessagingIdempotencyOptions _options;
    private readonly ILogger<IdempotencyStoreDeduplicationAdapter>? _logger;
    private readonly ConcurrentDictionary<string, ClaimInfo> _activeClaims = new(StringComparer.Ordinal);
    private bool _disposed;

    private readonly record struct ClaimInfo(
        Guid OwnerToken,
        int ConcurrencyVersion,
        DateTimeOffset ExpiresAt,
        TimeSpan RetentionDuration);

    /// <summary>
    /// Initializes a new instance of the <see cref="IdempotencyStoreDeduplicationAdapter"/> class.
    /// </summary>
    /// <param name="store">The underlying distributed idempotency store.</param>
    /// <param name="options">The configured idempotency options.</param>
    /// <param name="logger">The optional diagnostic logger.</param>
    /// <exception cref="ArgumentNullException"><paramref name="store"/> is <see langword="null"/>.</exception>
    public IdempotencyStoreDeduplicationAdapter(
        IIdempotencyStore store,
        IOptions<MessagingIdempotencyOptions>? options = null,
        ILogger<IdempotencyStoreDeduplicationAdapter>? logger = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _options = options?.Value ?? new MessagingIdempotencyOptions();
        _logger = logger;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="IdempotencyStoreDeduplicationAdapter"/> class with explicit options.
    /// </summary>
    /// <param name="store">The underlying distributed idempotency store.</param>
    /// <param name="options">The idempotency options.</param>
    /// <exception cref="ArgumentNullException"><paramref name="store"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    public IdempotencyStoreDeduplicationAdapter(
        IIdempotencyStore store,
        MessagingIdempotencyOptions options)
        : this(store, Options.Create(options ?? throw new ArgumentNullException(nameof(options))), null)
    {
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public async ValueTask<bool> TryAcquireAsync(
        string messageId,
        TimeSpan expiration,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var tenantId = _options.TenantId ?? Guid.Empty;
        var scope = ResolveScope(handlerScope: null);
        var key = CreateSafeIdempotencyKey(messageId);
        var fingerprint = _options.FingerprintProvider is not null
            ? _options.FingerprintProvider(messageId)
            : key.Value;

        var leaseDuration = expiration;
        var retentionBuffer = _options.RetentionBuffer > TimeSpan.Zero ? _options.RetentionBuffer : TimeSpan.Zero;
        var retentionDuration = leaseDuration + retentionBuffer;

        var result = await _store.TryAcquireAsync(
            tenantId,
            scope,
            key,
            fingerprint,
            leaseDuration,
            retentionDuration,
            cancellationToken).ConfigureAwait(false);

        if (result.Status is ClaimResultStatus.AcquiredNew or ClaimResultStatus.AcquiredStale)
        {
            var ownerToken = result.OwnerToken ?? Guid.Empty;
            var concurrencyVersion = result.ConcurrencyVersion ?? 1;
            var expiresAt = DateTimeOffset.UtcNow.Add(leaseDuration);

            _activeClaims[messageId] = new ClaimInfo(ownerToken, concurrencyVersion, expiresAt, retentionDuration);

            if (_activeClaims.Count > 10_000)
            {
                PruneExpiredClaims();
            }

            return true;
        }

        return false;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public async ValueTask ReleaseAsync(
        string messageId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var tenantId = _options.TenantId ?? Guid.Empty;
        var scope = ResolveScope(handlerScope: null);
        var key = CreateSafeIdempotencyKey(messageId);

        var ownerToken = Guid.Empty;
        var concurrencyVersion = 1;

        if (_activeClaims.TryRemove(messageId, out var claimInfo))
        {
            ownerToken = claimInfo.OwnerToken;
            concurrencyVersion = claimInfo.ConcurrencyVersion;
        }

        try
        {
            await _store.MarkFailedAsync(
                tenantId,
                scope,
                key,
                ownerToken,
                concurrencyVersion,
                cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (_logger is not null)
            {
                MessagingIdempotencyLog.FailedToReleaseClaim(_logger, ex, messageId);
            }
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public async ValueTask<DeduplicationClaim> TryAcquireClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var resolvedTenantId = ResolveTenantGuid(tenantId);
        var resolvedScope = ResolveScope(handlerScope);
        var key = CreateSafeIdempotencyKey(messageId);
        var fingerprint = _options.FingerprintProvider is not null
            ? _options.FingerprintProvider(messageId)
            : key.Value;

        var retentionBuffer = _options.RetentionBuffer > TimeSpan.Zero ? _options.RetentionBuffer : TimeSpan.Zero;
        var retentionDuration = leaseDuration + retentionBuffer;

        var result = await _store.TryAcquireAsync(
            resolvedTenantId,
            resolvedScope,
            key,
            fingerprint,
            leaseDuration,
            retentionDuration,
            cancellationToken).ConfigureAwait(false);

        if (result.Status is ClaimResultStatus.AcquiredNew or ClaimResultStatus.AcquiredStale)
        {
            var ownerToken = result.OwnerToken ?? Guid.Empty;
            var concurrencyVersion = result.ConcurrencyVersion ?? 1;
            return new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, ownerToken, concurrencyVersion);
        }

        var conflictOutcome = result.Status == ClaimResultStatus.InFlightConflict
            ? DeduplicationClaimOutcome.InFlightConflict
            : DeduplicationClaimOutcome.CompletedDuplicate;

        return new DeduplicationClaim(
            conflictOutcome,
            result.OwnerToken ?? Guid.Empty,
            result.ConcurrencyVersion ?? 0);
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public async ValueTask CompleteClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var resolvedTenantId = ResolveTenantGuid(tenantId);
        var resolvedScope = ResolveScope(handlerScope);
        var key = CreateSafeIdempotencyKey(messageId);
        var retentionDuration = _options.RetentionBuffer > TimeSpan.Zero
            ? _options.RetentionBuffer
            : TimeSpan.FromMinutes(5);
        var concurrencyVersion = claim.ConcurrencyVersion > 0 ? claim.ConcurrencyVersion : 1;

        try
        {
            await _store.MarkCompletedAsync(
                resolvedTenantId,
                resolvedScope,
                key,
                claim.OwnerToken,
                concurrencyVersion,
                statusCode: 200,
                headers: EmptyCompletionHeaders,
                responseBody: ReadOnlyMemory<byte>.Empty,
                retentionDuration: retentionDuration,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (_logger is not null)
            {
                MessagingIdempotencyLog.FailedToMarkClaimCompleted(_logger, ex, messageId);
            }
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageId"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public async ValueTask ReleaseClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        cancellationToken.ThrowIfCancellationRequested();

        var resolvedTenantId = ResolveTenantGuid(tenantId);
        var resolvedScope = ResolveScope(handlerScope);
        var key = CreateSafeIdempotencyKey(messageId);
        var concurrencyVersion = claim.ConcurrencyVersion > 0 ? claim.ConcurrencyVersion : 1;

        try
        {
            await _store.MarkFailedAsync(
                resolvedTenantId,
                resolvedScope,
                key,
                claim.OwnerToken,
                concurrencyVersion,
                cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception ex)
        {
            if (_logger is not null)
            {
                MessagingIdempotencyLog.FailedToReleaseClaim(_logger, ex, messageId);
            }
        }
    }

    private Guid ResolveTenantGuid(string? metadataTenantId)
    {
        if (string.IsNullOrWhiteSpace(metadataTenantId))
        {
            return _options.TenantId ?? Guid.Empty;
        }

        if (Guid.TryParse(metadataTenantId, out var parsed))
        {
            return parsed;
        }

        Span<byte> hash = stackalloc byte[32];
        SHA256.HashData(Encoding.UTF8.GetBytes(metadataTenantId), hash);

        Span<byte> guidBytes = hash[..16];
        // Stamp RFC 9562 Version 5 and Variant 1 bits for deterministic non-colliding UUID derivation
        guidBytes[6] = (byte)((guidBytes[6] & 0x0F) | 0x50);
        guidBytes[8] = (byte)((guidBytes[8] & 0x3F) | 0x80);
        return new Guid(guidBytes, bigEndian: true);
    }

    private string ResolveScope(string? handlerScope)
    {
        var baseScope = string.IsNullOrWhiteSpace(_options.Scope)
            ? MessagingIdempotencyOptions.DefaultScope
            : _options.Scope;

        if (string.IsNullOrWhiteSpace(handlerScope))
        {
            return baseScope;
        }

        var combined = $"{baseScope}:{handlerScope}";
        if (combined.Length <= MaxKeyLength)
        {
            return combined;
        }

        var hashHex = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(handlerScope)));
        var prefixMax = Math.Min(baseScope.Length, MaxKeyLength - 65);
        return $"{baseScope[..prefixMax]}:{hashHex}";
    }

    private static IdempotencyKey CreateSafeIdempotencyKey(string messageId)
    {
        if (messageId.Length <= MaxKeyLength)
        {
            return IdempotencyKey.Create(messageId);
        }

        var hashHex = Convert.ToHexStringLower(SHA256.HashData(Encoding.UTF8.GetBytes(messageId)));
        return IdempotencyKey.Create($"sha256:{hashHex}");
    }

    private void PruneExpiredClaims()
    {
        var now = DateTimeOffset.UtcNow;
        foreach (var kvp in _activeClaims)
        {
            if (kvp.Value.ExpiresAt <= now)
            {
                _activeClaims.TryRemove(kvp.Key, out _);
            }
        }
    }

    /// <summary>
    /// Clears locally cached active claim metadata tracked by this adapter.
    /// </summary>
    /// <remarks>
    /// Calling this method multiple times is safe and idempotent; it does not dispose the underlying <see cref="IIdempotencyStore"/>.
    /// </remarks>
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _activeClaims.Clear();
    }
}
