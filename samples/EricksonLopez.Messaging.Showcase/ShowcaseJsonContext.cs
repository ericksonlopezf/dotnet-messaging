// Copyright © Erickson Lopez. MIT License.
using System.Text.Json.Serialization;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Messaging.Showcase.Contracts;

namespace EricksonLopez.Messaging.Showcase;

[JsonSourceGenerationOptions(
    WriteIndented = false,
    DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
    PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase,
    GenerationMode = JsonSourceGenerationMode.Default)]
[JsonSerializable(typeof(PingMessage))]
[JsonSerializable(typeof(OrderFulfilledEvent))]
[JsonSerializable(typeof(ProcessPaymentCommand))]
[JsonSerializable(typeof(InventoryItemUpdatedEvent))]
[JsonSerializable(typeof(NotificationMessage))]
[JsonSerializable(typeof(BatchItemMessage))]
[JsonSerializable(typeof(ScheduledReportMessage))]
[JsonSerializable(typeof(ValidateCustomerMessage))]
[JsonSerializable(typeof(OrderPlacedEventV1))]
[JsonSerializable(typeof(OrderPlacedEventV2))]
[JsonSerializable(typeof(PartitionedOrderMessage))]
[JsonSerializable(typeof(OrderShippedDomainEvent))]
[JsonSerializable(typeof(CloudEvent<OrderShippedDomainEvent>))]
public sealed partial class ShowcaseJsonContext : JsonSerializerContext
{
}
