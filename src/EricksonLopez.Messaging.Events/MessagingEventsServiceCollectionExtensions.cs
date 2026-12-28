// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics.CodeAnalysis;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Messaging.Events;

/// <summary>
/// Provides extension methods for registering <see cref="MessagingEventPublisher"/> and CloudEvents handler adapters in an <see cref="IServiceCollection"/>.
/// </summary>
public static class MessagingEventsServiceCollectionExtensions
{
    /// <summary>
    /// Registers <see cref="MessagingEventPublisher"/> as the <see cref="IEventPublisher"/> implementation in the service container.
    /// </summary>
    /// <param name="services">The service collection to configure.</param>
    /// <param name="configureOptions">The delegate to configure publisher options, if specified.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingEventPublisher(
        this IServiceCollection services,
        Action<MessagingEventsOptions>? configureOptions = null)
    {
        if (services is null)
        {
            throw new ArgumentNullException(nameof(services), "Service collection cannot be null.");
        }

        var options = new MessagingEventsOptions();
        configureOptions?.Invoke(options);

        services.AddSingleton(options);
        services.AddScoped<IEventPublisher, MessagingEventPublisher>();
        return services;
    }

    /// <summary>
    /// Registers <see cref="CloudEventMessageHandlerAdapter{TEvent}"/> and a scoped <see cref="IEventHandler{TEvent}"/>
    /// so incoming <see cref="CloudEvent{TEvent}"/> messages dispatch to the event handler with ambient <see cref="EricksonLopez.Events.Context.EventContext"/>.
    /// </summary>
    /// <typeparam name="TEvent">The concrete event payload type.</typeparam>
    /// <typeparam name="THandler">The event handler implementation type.</typeparam>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingCloudEventHandler<
        TEvent,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IServiceCollection services)
        where TEvent : IEvent
        where THandler : class, IEventHandler<TEvent>
    {
        if (services is null)
        {
            throw new ArgumentNullException(nameof(services), "Service collection cannot be null.");
        }

        services.AddScoped<IEventHandler<TEvent>, THandler>();
        services.AddScoped<CloudEventMessageHandlerAdapter<TEvent>>();
        services.AddScoped<IMessageHandler<CloudEvent<TEvent>>>(static sp => sp.GetRequiredService<CloudEventMessageHandlerAdapter<TEvent>>());
        return services;
    }

    /// <summary>
    /// Registers <see cref="CloudEventMessageHandlerAdapter{TEvent}"/> and a scoped <see cref="IEnvelopeEventHandler{TEvent}"/>
    /// so incoming <see cref="CloudEvent{TEvent}"/> messages dispatch to the envelope handler with full CloudEvents metadata.
    /// </summary>
    /// <typeparam name="TEvent">The concrete event payload type.</typeparam>
    /// <typeparam name="THandler">The envelope event handler implementation type.</typeparam>
    /// <param name="services">The service collection to configure.</param>
    /// <returns>The configured <see cref="IServiceCollection"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddMessagingCloudEventEnvelopeHandler<
        TEvent,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(
        this IServiceCollection services)
        where TEvent : IEvent
        where THandler : class, IEnvelopeEventHandler<TEvent>
    {
        if (services is null)
        {
            throw new ArgumentNullException(nameof(services), "Service collection cannot be null.");
        }

        services.AddScoped<IEnvelopeEventHandler<TEvent>, THandler>();
        services.AddScoped<CloudEventMessageHandlerAdapter<TEvent>>();
        services.AddScoped<IMessageHandler<CloudEvent<TEvent>>>(static sp => sp.GetRequiredService<CloudEventMessageHandlerAdapter<TEvent>>());
        return services;
    }
}
