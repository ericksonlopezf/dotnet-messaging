// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Extends <see cref="IMessageDeduplicationStore"/> with tenant-scoped, handler-scoped, three-state lease lifecycle management
/// (<c>Acquired</c>, <c>CompletedDuplicate</c>, <c>InFlightConflict</c>) and explicit durable completion fencing.
/// </summary>
public interface IMessageIdempotencyLifecycleStore : IMessageDeduplicationStore
{
    /// <summary>
    /// Attempts to acquire an isolated processing lease for the specified message within the given tenant and handler scope.
    /// </summary>
    /// <param name="messageId">The unique message identifier.</param>
    /// <param name="tenantId">The optional tenant identifier from transport metadata.</param>
    /// <param name="handlerScope">The logical consumer or handler scope identifier.</param>
    /// <param name="leaseDuration">The maximum in-flight lease duration before a crashed worker's lease becomes reclaimable.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains the <see cref="DeduplicationClaim"/> outcome and fencing tokens.
    /// </returns>
    ValueTask<DeduplicationClaim> TryAcquireClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        TimeSpan leaseDuration,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks an acquired processing lease as durably completed so subsequent deliveries within the retention window are suppressed as <see cref="DeduplicationClaimOutcome.CompletedDuplicate"/>.
    /// </summary>
    /// <param name="messageId">The unique message identifier.</param>
    /// <param name="tenantId">The optional tenant identifier from transport metadata.</param>
    /// <param name="handlerScope">The logical consumer or handler scope identifier.</param>
    /// <param name="claim">The claim token returned by <see cref="TryAcquireClaimAsync"/>.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) completion operation.</returns>
    ValueTask CompleteClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases an acquired processing lease after a failed execution attempt so redeliveries can safely retry.
    /// </summary>
    /// <param name="messageId">The unique message identifier.</param>
    /// <param name="tenantId">The optional tenant identifier from transport metadata.</param>
    /// <param name="handlerScope">The logical consumer or handler scope identifier.</param>
    /// <param name="claim">The claim token returned by <see cref="TryAcquireClaimAsync"/>.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>A <see cref="ValueTask"/> representing the asynchronous (or synchronously completed) release operation.</returns>
    ValueTask ReleaseClaimAsync(
        string messageId,
        string? tenantId,
        string? handlerScope,
        DeduplicationClaim claim,
        CancellationToken cancellationToken = default);
}
