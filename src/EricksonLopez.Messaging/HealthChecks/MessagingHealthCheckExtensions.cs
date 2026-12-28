// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging;

/// <summary>
/// Provides extension methods for registering <see cref="MessagingHealthCheck"/> in health check services.
/// </summary>
public static class MessagingHealthCheckExtensions
{
    /// <summary>
    /// Registers a transient <see cref="MessagingHealthCheck"/> in the service collection.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingHealthCheck(this IServiceCollection services) =>
        AddMessagingHealthCheck(services, configureOptions: null);

    /// <summary>
    /// Registers a transient <see cref="MessagingHealthCheck"/> with custom options in the service collection.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configureOptions">Optional configuration action for <see cref="MessagingHealthCheckOptions"/>.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingHealthCheck(
        this IServiceCollection services,
        Action<MessagingHealthCheckOptions>? configureOptions)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configureOptions is not null)
        {
            services.Configure(configureOptions);
            var isolatedOptions = new MessagingHealthCheckOptions();
            configureOptions(isolatedOptions);
            services.AddTransient<IHealthCheck>(sp => new MessagingHealthCheck(
                sp.GetService<IMessagePublisher>(),
                sp.GetService<IMessageTransport>(),
                sp.GetService<IMessageConsumer>(),
                Options.Create(isolatedOptions)));
            return services;
        }

        services.AddTransient<IHealthCheck, MessagingHealthCheck>();
        return services;
    }

    /// <summary>
    /// Registers a transient <see cref="MessagingHealthCheck"/> configured specifically for process liveness probes.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configureOptions">Optional configuration action for <see cref="MessagingHealthCheckOptions"/>.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingLivenessCheck(
        this IServiceCollection services,
        Action<MessagingHealthCheckOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        return services.AddMessagingHealthCheck(opts =>
        {
            opts.Mode = MessagingHealthCheckMode.Liveness;
            configureOptions?.Invoke(opts);
        });
    }

    /// <summary>
    /// Registers a transient <see cref="MessagingHealthCheck"/> configured specifically for operational readiness probes.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configureOptions">Optional configuration action for <see cref="MessagingHealthCheckOptions"/>.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingReadinessCheck(
        this IServiceCollection services,
        Action<MessagingHealthCheckOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        return services.AddMessagingHealthCheck(opts =>
        {
            opts.Mode = MessagingHealthCheckMode.Readiness;
            configureOptions?.Invoke(opts);
        });
    }
}
