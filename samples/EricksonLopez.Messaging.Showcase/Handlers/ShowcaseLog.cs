// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Showcase.Handlers;

internal static partial class ShowcaseLog
{
    [LoggerMessage(
        EventId = 8001,
        Level = LogLevel.Debug,
        Message = "--> [PingHandler] Payload={Payload} | MessageId={MessageId}")]
    public static partial void PingHandled(ILogger logger, string payload, string messageId);

    [LoggerMessage(
        EventId = 8002,
        Level = LogLevel.Information,
        Message = "--> [OrderFulfilledHandler] OrderId={OrderId} {OrderNumber} Total={Total} | MessageId={MessageId}")]
    public static partial void OrderFulfilled(ILogger logger, Guid orderId, string orderNumber, decimal total, string messageId);

    [LoggerMessage(
        EventId = 8003,
        Level = LogLevel.Information,
        Message = "--> [OrderPlacedV1Handler] {OrderNumber} Amount={Amount}")]
    public static partial void OrderPlacedV1(ILogger logger, string orderNumber, decimal amount);

    [LoggerMessage(
        EventId = 8004,
        Level = LogLevel.Information,
        Message = "--> [OrderPlacedV2Handler] {OrderNumber} {Currency} via {Channel} | MessageId={MessageId}")]
    public static partial void OrderPlacedV2(ILogger logger, string orderNumber, string currency, string channel, string messageId);

    [LoggerMessage(
        EventId = 8005,
        Level = LogLevel.Information,
        Message = "--> [ProcessPaymentHandler] PaymentId={PaymentId} {Amount} {Currency} | MessageId={MessageId}")]
    public static partial void ProcessPayment(ILogger logger, Guid paymentId, decimal amount, string currency, string messageId);

    [LoggerMessage(
        EventId = 8006,
        Level = LogLevel.Information,
        Message = "--> [InventoryItemUpdatedHandler] SKU={Sku} Qty={Qty} Price={Price}")]
    public static partial void InventoryUpdated(ILogger logger, string sku, int qty, decimal price);

    [LoggerMessage(
        EventId = 8007,
        Level = LogLevel.Information,
        Message = "--> [NotificationHandler] NotificationId={Id} Body={Body}")]
    public static partial void NotificationHandled(ILogger logger, Guid id, string body);

    [LoggerMessage(
        EventId = 8008,
        Level = LogLevel.Debug,
        Message = "--> [BatchItemHandler] ItemId={ItemId} Op={Operation}")]
    public static partial void BatchItemHandled(ILogger logger, Guid itemId, string operation);

    [LoggerMessage(
        EventId = 8009,
        Level = LogLevel.Information,
        Message = "--> [ScheduledReportHandler] ReportId={Id} Name={Name} ScheduledAt={At}")]
    public static partial void ScheduledReportHandled(ILogger logger, Guid id, string name, DateTimeOffset at);

    [LoggerMessage(
        EventId = 8010,
        Level = LogLevel.Warning,
        Message = "--> [ValidateCustomerHandler] Validation failed for CustomerId={Id}")]
    public static partial void CustomerValidationFailed(ILogger logger, Guid id);

    [LoggerMessage(
        EventId = 8011,
        Level = LogLevel.Information,
        Message = "--> [ValidateCustomerHandler] Valid: CustomerId={Id} Email={Email}")]
    public static partial void CustomerValidationSucceeded(ILogger logger, Guid id, string email);

    [LoggerMessage(
        EventId = 8012,
        Level = LogLevel.Information,
        Message = "--> [OrderShippedEventHandler] OrderId={OrderId} Tracking={Tracking}")]
    public static partial void OrderShippedEventHandled(ILogger logger, Guid orderId, string tracking);

    [LoggerMessage(
        EventId = 8013,
        Level = LogLevel.Information,
        Message = "--> [OrderShippedEnvelopeEventHandler] OrderId={OrderId} EnvelopeId={EnvelopeId}")]
    public static partial void OrderShippedEnvelopeHandled(ILogger logger, Guid orderId, Guid envelopeId);
}
