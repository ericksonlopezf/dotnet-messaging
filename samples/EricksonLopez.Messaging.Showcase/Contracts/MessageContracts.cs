// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;

namespace EricksonLopez.Messaging.Showcase.Contracts;

[MessageType("ping.v1")]
public sealed record PingMessage(string Payload) : IMessage;

[MessageType("orders.fulfilled.v1")]
public sealed record OrderFulfilledEvent(
    Guid OrderId,
    string OrderNumber,
    decimal TotalAmount) : IMessage;

[MessageType("payments.process.v1")]
public sealed record ProcessPaymentCommand(
    Guid PaymentId,
    string OrderNumber,
    decimal Amount,
    string Currency) : IMessage;

[MessageType("inventory.updated.v1")]
public sealed record InventoryItemUpdatedEvent(
    string Sku,
    int QuantityAvailable,
    decimal UnitPrice) : IMessage;

[MessageType("notifications.v1")]
public sealed record NotificationMessage(Guid NotificationId, string Body) : IMessage;

[MessageType("batch.items.v1")]
public sealed record BatchItemMessage(Guid ItemId, string Operation) : IMessage;

[MessageType("reports.scheduled.v1")]
public sealed record ScheduledReportMessage(
    Guid ReportId,
    string ReportName,
    DateTimeOffset ScheduledAt) : IMessage;

[MessageType("customers.validate.v1")]
public sealed record ValidateCustomerMessage(Guid CustomerId, string Email) : IMessage;

[MessageType("orders.placed.v1")]
public sealed record OrderPlacedEventV1(
    Guid OrderId,
    string OrderNumber,
    decimal Amount) : IMessage;

[MessageType("orders.placed.v2")]
public sealed record OrderPlacedEventV2(
    Guid OrderId,
    string OrderNumber,
    decimal Amount,
    string Currency,
    string Channel) : IMessage;

[MessageType("orders.partitioned.v1")]
public sealed record PartitionedOrderMessage(Guid OrderId, [property: PartitionKey] string Region) : IMessage;

public sealed record OrderShippedDomainEvent(
    EventId Id,
    DateTimeOffset OccurredAt,
    Guid OrderId,
    string TrackingNumber) : IEvent;
