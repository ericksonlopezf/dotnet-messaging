// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Configures message deduplication behavior in the message processing pipeline.
/// </summary>
public sealed class MessageDeduplicationOptions
{
    /// <summary>
    /// Gets or sets the duration for which processed message identifiers are retained to prevent duplicate handling.
    /// </summary>
    /// <value>The retention duration. Defaults to 24 hours.</value>
    public TimeSpan Expiration { get; set; } = TimeSpan.FromHours(24);

    /// <summary>
    /// Gets or sets a value indicating whether message deduplication is actively enforced.
    /// </summary>
    /// <value><see langword="true"/> to enforce message deduplication; otherwise, <see langword="false"/>. Defaults to <see langword="true"/>.</value>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum number of message identifiers retained in memory before LRU eviction occurs.
    /// </summary>
    /// <value>The maximum capacity limit, in message entries. Defaults to <c>100,000</c>.</value>
    public int MaxCapacity { get; set; } = 100_000;

    /// <summary>
    /// Gets or sets a value indicating whether duplicate deliveries arriving while the primary handler is still actively
    /// in flight should return <c>Messaging.Deduplication.InFlightConflict</c>.
    /// </summary>
    /// <value>
    /// <see langword="true"/> to return an in-flight conflict error so the consumer issues <c>NackRequeue</c> for strict
    /// crash-safe broker redelivery protection; <see langword="false"/> for backward compatibility with in-process concurrent fan-in callers.
    /// Defaults to <see langword="false"/>.
    /// </value>
    public bool RejectInFlightDuplicates { get; set; }
}
