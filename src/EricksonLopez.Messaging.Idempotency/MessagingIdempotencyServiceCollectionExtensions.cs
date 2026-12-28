// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Idempotency;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Provides extension methods for registering the distributed idempotency deduplication adapter in an <see cref="IServiceCollection"/>.
/// </summary>
public static class MessagingIdempotencyServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="IdempotencyStoreDeduplicationAdapter"/> as the <see cref="IMessageDeduplicationStore"/>
    /// and <see cref="IMessageIdempotencyLifecycleStore"/> implementation in the service container.
    /// Uses <c>RemoveAll&lt;IMessageDeduplicationStore&gt;()</c> to ensure registration order resilience
    /// whether called before or after <c>AddMessaging()</c>.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configure">The optional delegate to configure <see cref="MessagingIdempotencyOptions"/>.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingIdempotency(
        this IServiceCollection services,
        Action<MessagingIdempotencyOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configure is not null)
        {
            services.Configure(configure);
        }

        services.RemoveAll<IMessageDeduplicationStore>();
        services.RemoveAll<IMessageIdempotencyLifecycleStore>();
        services.RemoveAll<IdempotencyStoreDeduplicationAdapter>();

        services.AddSingleton<IdempotencyStoreDeduplicationAdapter>();
        services.AddSingleton<IMessageDeduplicationStore>(static sp => sp.GetRequiredService<IdempotencyStoreDeduplicationAdapter>());
        services.AddSingleton<IMessageIdempotencyLifecycleStore>(static sp => sp.GetRequiredService<IdempotencyStoreDeduplicationAdapter>());

        return services;
    }
}
