// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.HealthChecks;

/// <summary>
/// Configuration options for messaging health checks.
/// </summary>
public sealed class MessagingHealthCheckOptions
{
    /// <summary>
    /// Gets or sets the evaluation mode for the health check.
    /// </summary>
    /// <value>Defaults to <see cref="MessagingHealthCheckMode.Auto"/>.</value>
    public MessagingHealthCheckMode Mode { get; set; } = MessagingHealthCheckMode.Auto;

    /// <summary>
    /// Gets or sets a value indicating whether publisher registration is required for a healthy check.
    /// </summary>
    /// <value><see langword="true"/> if an <see cref="Contracts.IMessagePublisher"/> registration is required; otherwise, <see langword="false"/>. Defaults to <see langword="true"/>.</value>
    public bool RequirePublisher { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether physical transport readiness is validated when available.
    /// </summary>
    /// <value><see langword="true"/> to invoke <see cref="Transport.ITransportReadinessCheck"/> when implemented; otherwise, <see langword="false"/>. Defaults to <see langword="true"/>.</value>
    public bool ValidateTransportReadiness { get; set; } = true;
}
