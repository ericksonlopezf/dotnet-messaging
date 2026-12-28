// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Generated;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

public sealed class Level04_AdvancedIntegration : ILevel
{
    public int LevelNumber => 4;
    public string Title => "Advanced Integration (Generators, CloudEvents Bridge & Dispatcher)";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L4 — Advanced Integration (Compile-Time Generators & Events Bridge)");

        // 1. Roslyn Incremental Generator: AddGeneratedMessagingHandlers + GeneratedMessagingJsonSerializerContext + GeneratedMessagingPartitionKeyResolver
        var genBuilder = Host.CreateApplicationBuilder();
        genBuilder.Services.AddMessaging();
        genBuilder.Services.AddGeneratedMessagingHandlers();
        using var genApp = genBuilder.Build();
        await genApp.StartAsync();

        var generatedPartitionResolver = genApp.Services.GetRequiredService<IPartitionKeyResolver>();
        var partitionedMsg = new PartitionedOrderMessage(Guid.NewGuid(), "EU-WEST");
        var generatedKey = generatedPartitionResolver.Resolve(partitionedMsg);
        Console.WriteLine($"[L4-A] GeneratedMessagingPartitionKeyResolver.Resolve: '{generatedKey}'");

        var genSerializer = new NativeAotJsonSerializer(GeneratedMessagingJsonSerializerContext.Default);
        var genPayload = genSerializer.Serialize(partitionedMsg);
        var genDecoded = genSerializer.Deserialize<PartitionedOrderMessage>(genPayload);
        Console.WriteLine($"[L4-A] GeneratedMessagingJsonSerializerContext roundtrip: OrderId={genDecoded.OrderId}, Region={genDecoded.Region}");

        var prop = partitionedMsg.GetType().GetProperty("Region");
        var attr = prop?.GetCustomAttributes(typeof(PartitionKeyAttribute), true);
        Console.WriteLine($"[L4-A] PartitionKeyAttribute on 'Region': {attr?.Length > 0}");

        // 2. Events & CNCF CloudEvents v1.0 Bridge
        var eventsBuilder = Host.CreateApplicationBuilder();
        eventsBuilder.Services.AddMessaging();
        eventsBuilder.Services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(ShowcaseJsonContext.Default);
        eventsBuilder.Services.AddMessagingEventPublisher(opts =>
        {
            opts.ThrowOnFailure = false;
            opts.UseCloudEventsEnvelope = true;
            opts.PropagateCloudEventsHeaders = true;
            opts.DefaultSource = "urn:ericksonlopez:messaging:showcase";
            opts.SchemaBaseUri = new Uri("https://schemas.ericksonlopez.dev/events/");
            opts.DestinationResolver = type => type == typeof(OrderShippedDomainEvent)
                ? "orders.shipped.event.v1"
                : $"{type.Name.ToLowerInvariant()}.v1";
            opts.OnPublishFailed = (ev, err) =>
                Console.WriteLine($"[L4-B] OnPublishFailed callback: {ev.Id} -> {err.Code}");
        });
        eventsBuilder.Services.AddMessagingCloudEventHandler<OrderShippedDomainEvent, OrderShippedEventHandler>();
        eventsBuilder.Services.AddMessagingCloudEventEnvelopeHandler<OrderShippedDomainEvent, OrderShippedEnvelopeEventHandler>();

        using var eventsApp = eventsBuilder.Build();
        await eventsApp.StartAsync();

        using var eventScope = eventsApp.Services.CreateScope();
        var eventPublisher = eventScope.ServiceProvider.GetRequiredService<IEventPublisher>();
        var shippedEvent = new OrderShippedDomainEvent(
            EventId.New(),
            DateTimeOffset.UtcNow,
            Guid.NewGuid(),
            "TRK-990123");

        await eventPublisher.PublishAsync(shippedEvent);
        Console.WriteLine("[L4-B] IEventPublisher.PublishAsync (CloudEvents mode) succeeded.");

        if (eventPublisher is MessagingEventPublisher concreteEventPub)
        {
            var eventEnvelope = new EventEnvelope<OrderShippedDomainEvent>(shippedEvent);
            await concreteEventPub.PublishEnvelopeAsync(eventEnvelope);
            Console.WriteLine("[L4-B] MessagingEventPublisher.PublishEnvelopeAsync succeeded.");

            var cloudEvent = new CloudEvent<OrderShippedDomainEvent>(
                id: shippedEvent.Id.Value.ToString("N"),
                source: new Uri("urn:ericksonlopez:messaging:showcase"),
                type: "orders.shipped.event.v1",
                data: shippedEvent,
                time: shippedEvent.OccurredAt);
            await concreteEventPub.PublishCloudEventAsync(cloudEvent);
            Console.WriteLine("[L4-B] MessagingEventPublisher.PublishCloudEventAsync succeeded.");

            var adapter = eventScope.ServiceProvider.GetRequiredService<CloudEventMessageHandlerAdapter<OrderShippedDomainEvent>>();
            var adapterCtx = new MessageContext(
                TransportMessageMetadata.Create("orders.shipped.event.v1"),
                eventScope.ServiceProvider,
                CancellationToken.None);
            var adapterResult = await adapter.HandleAsync(cloudEvent, adapterCtx, CancellationToken.None);
            ShowcasePrinter.PrintResult("L4-B CloudEventMessageHandlerAdapter.HandleAsync", adapterResult);
        }

        // 3. Direct Dispatcher + IKnownMessageTypeRegistry
        var dispatcher = genApp.Services.GetRequiredService<IMessageDispatcher>();
        if (dispatcher is IKnownMessageTypeRegistry knownRegistry)
        {
            Console.WriteLine($"[L4-C] IsKnownMessageType('ping.v1')    : {knownRegistry.IsKnownMessageType("ping.v1")}");
            Console.WriteLine($"[L4-C] IsKnownMessageType('unknown.v9'): {knownRegistry.IsKnownMessageType("unknown.v9")}");
        }

        var ping = new PingMessage("dispatcher-test");
        var payload = genSerializer.Serialize(ping);
        var meta = TransportMessageMetadata.Create("ping.v1", correlationId: "corr-dispatch-001");

        var dispatchResult = await dispatcher.DispatchAsync(
            messageType: "ping.v1",
            payload: payload,
            metadata: meta,
            serviceProvider: genApp.Services,
            cancellationToken: CancellationToken.None);

        ShowcasePrinter.PrintResult("L4-C IMessageDispatcher.DispatchAsync", dispatchResult);

        await eventsApp.StopAsync();
        await genApp.StopAsync();
    }
}
