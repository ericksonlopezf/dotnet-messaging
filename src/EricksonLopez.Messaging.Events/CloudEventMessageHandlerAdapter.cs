// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Context;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;

namespace EricksonLopez.Messaging.Events;

/// <summary>
/// Adapts an incoming <see cref="CloudEvent{TData}"/> message received via <see cref="IMessageHandler{TMessage}"/>
/// into an <see cref="EricksonLopez.Events.Envelopes.EventEnvelope{TEvent}"/>, establishing ambient
/// <see cref="EventContext"/> and dispatching to <see cref="IEnvelopeEventHandler{TEvent}"/> or <see cref="IEventHandler{TEvent}"/>.
/// </summary>
/// <typeparam name="TEvent">The concrete event payload type.</typeparam>
public sealed class CloudEventMessageHandlerAdapter<TEvent> : IMessageHandler<CloudEvent<TEvent>>
    where TEvent : IEvent
{
    private readonly IServiceProvider _serviceProvider;

    /// <summary>
    /// Initializes a new instance of the <see cref="CloudEventMessageHandlerAdapter{TEvent}"/> class.
    /// </summary>
    /// <param name="serviceProvider">The scoped service provider used to resolve event handlers.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public CloudEventMessageHandlerAdapter(IServiceProvider serviceProvider)
    {
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="context"/> is <see langword="null"/>.</exception>
    public async ValueTask<EricksonLopez.Result.Result> HandleAsync(
        CloudEvent<TEvent> message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(context);

        var envelope = message.ToEventEnvelope();
        var contextProvider = context.ServiceProvider;

        using (EventContext.SetCurrent(envelope))
        {
            var envelopeHandler = contextProvider.GetService<IEnvelopeEventHandler<TEvent>>()
                ?? _serviceProvider.GetService<IEnvelopeEventHandler<TEvent>>();
            if (envelopeHandler is not null)
            {
                await envelopeHandler.HandleAsync(envelope, cancellationToken).ConfigureAwait(false);
                return EricksonLopez.Result.Result.Success();
            }

            var eventHandler = contextProvider.GetService<IEventHandler<TEvent>>()
                ?? _serviceProvider.GetService<IEventHandler<TEvent>>();
            if (eventHandler is not null)
            {
                await eventHandler.HandleAsync(envelope.Payload, cancellationToken).ConfigureAwait(false);
                return EricksonLopez.Result.Result.Success();
            }
        }

        return EricksonLopez.Result.Result.Failure(Error.NotFound(
            code: "Messaging.Events.HandlerNotFound",
            description: $"No IEnvelopeEventHandler<{typeof(TEvent).Name}> or IEventHandler<{typeof(TEvent).Name}> is registered in the service provider."));
    }
}
