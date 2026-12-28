# Level 04: Advanced Integration (Generators, CloudEvents Bridge & Dispatcher)

## Overview
Level 04 demonstrates compile-time zero-reflection handler and JSON metadata generation via `EricksonLopez.Messaging.Generators`, CNCF CloudEvents v1.0 bridging via `EricksonLopez.Messaging.Events`, `[PartitionKey]` routing, `IKnownMessageTypeRegistry`, and direct dispatcher invocation.

---

## 1. Compile-Time Source Generation (`MessagingIncrementalGenerator`)

Referencing `EricksonLopez.Messaging.Generators` with `OutputItemType="Analyzer" ReferenceOutputAssembly="false"` emits `AddGeneratedMessagingHandlers()`, `GeneratedMessagingJsonSerializerContext`, and `GeneratedMessagingPartitionKeyResolver`:

```csharp
builder.Services.AddMessaging();
builder.Services.AddGeneratedMessagingHandlers();

var resolver = app.Services.GetRequiredService<IPartitionKeyResolver>();
var key = resolver.Resolve(new PartitionedOrderMessage(Guid.NewGuid(), "EU-WEST"));

var serializer = new NativeAotJsonSerializer(GeneratedMessagingJsonSerializerContext.Default);
```

---

## 2. Domain Event & CNCF CloudEvents v1.0 Bridge (`EricksonLopez.Messaging.Events`)

In-process `IEvent` contracts and `IEventEnvelope<TEvent>` wrappers are bridged onto distributed message transports with full CNCF CloudEvents v1.0 support:

```csharp
builder.Services.AddMessaging();
builder.Services.AddMessagingEventPublisher(options =>
{
    options.ThrowOnFailure = false;
    options.UseCloudEventsEnvelope = true;
    options.PropagateCloudEventsHeaders = true;
    options.DefaultSource = "urn:ericksonlopez:messaging:showcase";
    options.SchemaBaseUri = new Uri("https://schemas.ericksonlopez.dev/events/");
    options.DestinationResolver = type => $"{type.Name.ToLowerInvariant()}.v1";
});

builder.Services.AddMessagingCloudEventHandler<OrderShippedDomainEvent, OrderShippedEventHandler>();
builder.Services.AddMessagingCloudEventEnvelopeHandler<OrderShippedDomainEvent, OrderShippedEnvelopeEventHandler>();
```

`MessagingEventPublisher` exposes `PublishAsync<TEvent>`, `PublishEnvelopeAsync<TEvent>`, and `PublishCloudEventAsync<TEvent>`, while `CloudEventMessageHandlerAdapter<TEvent>` unwraps incoming `CloudEvent<TEvent>` payloads back into ambient `EventContext`.

---

## 3. Partition Key Routing (`[PartitionKey]`)

For distributed stream brokers (Apache Kafka, Azure Service Bus Sessions, AWS SQS FIFO) and partitioned in-memory channels, strict in-order processing is achieved by decorating partitioning properties with `[PartitionKey]`:

```csharp
[MessageType("orders.partitioned.v1")]
public sealed record PartitionedOrderMessage(
    Guid OrderId,
    [property: PartitionKey] string Region) : IMessage;
```

---

## 4. Direct Low-Level Dispatch & `IKnownMessageTypeRegistry`

```csharp
var dispatcher = serviceProvider.GetRequiredService<IMessageDispatcher>();
if (dispatcher is IKnownMessageTypeRegistry knownRegistry)
{
    bool known = knownRegistry.IsKnownMessageType("ping.v1");
}

ReadOnlyMemory<byte> payload = serializer.Serialize(ping);
var metadata = TransportMessageMetadata.Create("ping.v1", correlationId: "corr-001");

ValueTask<Result> dispatchResult = await dispatcher.DispatchAsync(
    messageType: "ping.v1",
    payload: payload,
    metadata: metadata,
    serviceProvider: serviceScope.ServiceProvider,
    cancellationToken: cancellationToken);
```
