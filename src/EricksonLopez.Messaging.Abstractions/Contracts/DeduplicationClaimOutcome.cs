// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Represents the outcome of attempting to acquire a contextual message deduplication lease.
/// </summary>
public enum DeduplicationClaimOutcome
{
    /// <summary>
    /// Specifies that processing rights were acquired for this message execution scope.
    /// </summary>
    Acquired = 0,

    /// <summary>
    /// Specifies that the message has already been durably processed to completion within the retention window and should be acknowledged without re-execution.
    /// </summary>
    CompletedDuplicate = 1,

    /// <summary>
    /// Specifies that another worker currently holds an active in-flight lease for this message; acknowledging prematurely would risk data loss if that worker crashes.
    /// </summary>
    InFlightConflict = 2
}
