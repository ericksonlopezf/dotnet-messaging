// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Encapsulates a contextual message deduplication lease decision and its fencing metadata.
/// </summary>
/// <remarks>
/// A <see langword="default"/>(<see cref="DeduplicationClaim"/>) instance has <see cref="Outcome"/> equal to
/// <see cref="DeduplicationClaimOutcome.Acquired"/>, an empty <see cref="OwnerToken"/> (<see cref="Guid.Empty"/>),
/// and <see cref="ConcurrencyVersion"/> equal to <c>0</c>; always construct claims via the deduplication store.
/// </remarks>
/// <param name="Outcome">The lease acquisition decision.</param>
/// <param name="OwnerToken">The unique lease owner token used to fence completion or release transitions.</param>
/// <param name="ConcurrencyVersion">The optimistic concurrency version associated with the lease.</param>
public readonly record struct DeduplicationClaim(
    DeduplicationClaimOutcome Outcome,
    Guid OwnerToken = default,
    int ConcurrencyVersion = 0);
