// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.HealthChecks;

/// <summary>
/// Provides specialized health checks distinguishing process liveness from operational transport readiness.
/// </summary>
public sealed class MessagingHealthCheck : IHealthCheck
{
    private readonly IMessagePublisher? _publisher;
    private readonly IMessageTransport? _transport;
    private readonly IMessageConsumer? _consumer;
    private readonly MessagingHealthCheckOptions _options;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingHealthCheck"/> class with the specified message publisher.
    /// Preserves binary backward compatibility with v1.0 assemblies.
    /// </summary>
    /// <param name="publisher">The message publisher instance to check, if registered.</param>
    public MessagingHealthCheck(IMessagePublisher? publisher)
        : this(publisher, null, null, null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingHealthCheck"/> class with the specified messaging dependencies.
    /// </summary>
    /// <param name="publisher">The message publisher instance to check, if registered.</param>
    /// <param name="transport">The message transport instance to check, if registered.</param>
    /// <param name="consumer">The message consumer instance to check, if registered.</param>
    /// <param name="options">The health check configuration options, if specified.</param>
    public MessagingHealthCheck(
        IMessagePublisher? publisher = null,
        IMessageTransport? transport = null,
        IMessageConsumer? consumer = null,
        IOptions<MessagingHealthCheckOptions>? options = null)
    {
        _publisher = publisher;
        _transport = transport;
        _consumer = consumer;
        _options = options?.Value ?? new MessagingHealthCheckOptions();
    }

    /// <summary>
    /// Runs the health check, returning the status of the registered messaging components.
    /// </summary>
    /// <param name="context">A context object associated with the current execution.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the health check.</param>
    /// <returns>
    /// A <see cref="Task{TResult}"/> representing the asynchronous operation. The result is a
    /// <see cref="HealthCheckResult"/> indicating liveness, readiness, or composite messaging health status.
    /// </returns>
    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var mode = _options.Mode;
        if (mode == MessagingHealthCheckMode.Auto && context?.Registration?.Tags is { } tags)
        {
            if (tags.Contains("live", StringComparer.OrdinalIgnoreCase) ||
                tags.Contains("liveness", StringComparer.OrdinalIgnoreCase))
            {
                mode = MessagingHealthCheckMode.Liveness;
            }
            else if (tags.Contains("ready", StringComparer.OrdinalIgnoreCase) ||
                     tags.Contains("readiness", StringComparer.OrdinalIgnoreCase))
            {
                mode = MessagingHealthCheckMode.Readiness;
            }
        }

        return mode switch
        {
            MessagingHealthCheckMode.Liveness => CheckLiveness(),
            MessagingHealthCheckMode.Readiness => await CheckReadinessAsync(cancellationToken).ConfigureAwait(false),
            _ => await CheckCompositeAsync(cancellationToken).ConfigureAwait(false)
        };
    }

    private HealthCheckResult CheckLiveness()
    {
        if (_publisher is null && _transport is null && _consumer is null)
        {
            return HealthCheckResult.Degraded("No messaging components (publisher, transport, or consumer) are registered in DI.");
        }

        if (_options.RequirePublisher && _publisher is null)
        {
            return HealthCheckResult.Degraded("Message publisher is not registered in the service provider.");
        }

        return HealthCheckResult.Healthy("Messaging components are registered and alive in the host process.");
    }

    private async Task<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken)
    {
        var liveness = CheckLiveness();
        if (liveness.Status != HealthStatus.Healthy)
        {
            return liveness;
        }

        if (_options.ValidateTransportReadiness && _transport is ITransportReadinessCheck readinessCheck)
        {
            try
            {
                var transportResult = await readinessCheck.CheckReadinessAsync(cancellationToken).ConfigureAwait(false);
                return transportResult;
            }
            catch (Exception ex)
            {
                return HealthCheckResult.Unhealthy($"Transport readiness check threw an exception: {ex.Message}", ex);
            }
        }

        return HealthCheckResult.Healthy("Messaging transport is active and ready to process messages.");
    }

    private async Task<HealthCheckResult> CheckCompositeAsync(CancellationToken cancellationToken)
    {
        if (_publisher is null)
        {
            return HealthCheckResult.Degraded("Message publisher is not registered in the service provider.");
        }

        if (_options.ValidateTransportReadiness && _transport is ITransportReadinessCheck readinessCheck)
        {
            try
            {
                var transportResult = await readinessCheck.CheckReadinessAsync(cancellationToken).ConfigureAwait(false);
                return transportResult;
            }
            catch (Exception ex)
            {
                return HealthCheckResult.Unhealthy($"Transport readiness check threw an exception: {ex.Message}", ex);
            }
        }

        return HealthCheckResult.Healthy("Messaging transport is active and ready to publish messages.");
    }
}
