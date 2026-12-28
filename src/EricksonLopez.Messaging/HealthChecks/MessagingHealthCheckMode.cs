// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.HealthChecks;

/// <summary>
/// Defines evaluation modes for messaging health checks.
/// </summary>
public enum MessagingHealthCheckMode
{
    /// <summary>
    /// Automatically infers the evaluation mode from registration tags (<c>"live"</c>/<c>"liveness"</c> vs <c>"ready"</c>/<c>"readiness"</c>).
    /// </summary>
    Auto = 0,

    /// <summary>
    /// Evaluates liveness: verifies process vitality and dependency injection container registrations.
    /// </summary>
    Liveness = 1,

    /// <summary>
    /// Evaluates readiness: verifies transport connectivity, consumer state, and operational readiness.
    /// </summary>
    Readiness = 2
}
