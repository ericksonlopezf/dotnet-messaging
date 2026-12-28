// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Idempotency;

/// <summary>
/// Specifies configuration options for distributed idempotency and message deduplication.
/// </summary>
public sealed class MessagingIdempotencyOptions
{
    /// <summary>
    /// Specifies the default scope for messaging deduplication claims.
    /// </summary>
    public const string DefaultScope = "messaging.deduplication";

    /// <summary>
    /// Gets or sets the scope namespace used when claiming idempotency leases in the underlying store.
    /// </summary>
    /// <value>A scope identifier string. The default value is <c>"messaging.deduplication"</c> (<see cref="DefaultScope"/>).</value>
    public string Scope { get; set; } = DefaultScope;

    /// <summary>
    /// Gets or sets the optional tenant identifier for multi-tenant isolation.
    /// </summary>
    /// <value>A tenant identifier, or <see langword="null"/> (mapped to <see cref="Guid.Empty"/>). The default value is <see langword="null"/>.</value>
    public Guid? TenantId { get; set; }

    /// <summary>
    /// Gets or sets an additional retention buffer added to the lease duration to prevent premature record cleanup.
    /// </summary>
    /// <value>A non-negative duration added to the lease window. The default value is <see cref="TimeSpan.Zero"/>.</value>
    public TimeSpan RetentionBuffer { get; set; } = TimeSpan.Zero;

    /// <summary>
    /// Gets or sets an optional delegate used to compute the fingerprint for a given message identifier.
    /// </summary>
    /// <value>A delegate returning the fingerprint string, or <see langword="null"/> to use the normalized message identifier. The default value is <see langword="null"/>.</value>
    public Func<string, string>? FingerprintProvider { get; set; }

    /// <summary>
    /// Sets the tenant identifier fluently from a <see cref="Guid"/>.
    /// </summary>
    /// <param name="tenantId">The tenant identifier.</param>
    /// <returns>This options instance for fluent chaining.</returns>
    public MessagingIdempotencyOptions WithTenantId(Guid? tenantId)
    {
        TenantId = tenantId;
        return this;
    }

    /// <summary>
    /// Sets the scope fluently.
    /// </summary>
    /// <param name="scope">The scope string.</param>
    /// <returns>This options instance for fluent chaining.</returns>
    public MessagingIdempotencyOptions WithScope(string scope)
    {
        Scope = scope;
        return this;
    }

    /// <summary>
    /// Sets the retention buffer fluently.
    /// </summary>
    /// <param name="retentionBuffer">The retention buffer duration.</param>
    /// <returns>This options instance for fluent chaining.</returns>
    public MessagingIdempotencyOptions WithRetentionBuffer(TimeSpan retentionBuffer)
    {
        RetentionBuffer = retentionBuffer;
        return this;
    }

    /// <summary>
    /// Sets the fingerprint provider fluently.
    /// </summary>
    /// <param name="fingerprintProvider">The fingerprint provider delegate.</param>
    /// <returns>This options instance for fluent chaining.</returns>
    public MessagingIdempotencyOptions WithFingerprintProvider(Func<string, string>? fingerprintProvider)
    {
        FingerprintProvider = fingerprintProvider;
        return this;
    }
}
