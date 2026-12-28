// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Handlers;

using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

public sealed class PingHandler : IMessageHandler<PingMessage>
{
    private readonly ILogger<PingHandler> _logger;

    public PingHandler(ILogger<PingHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        PingMessage message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.PingHandled(_logger, message.Payload, context.Metadata.MessageId);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class ShowcaseHandlerRegistration : HandlerRegistrationBase
{
    public ShowcaseHandlerRegistration(string typeName) : base(typeName) { }

    public override void Register(DefaultMessageDispatcher dispatcher)
    {
        dispatcher.RegisterHandler<PingMessage, PingHandler>(TypeName);
    }
}

public sealed class OrderFulfilledHandler : IMessageHandler<OrderFulfilledEvent>
{
    private readonly ILogger<OrderFulfilledHandler> _logger;

    public OrderFulfilledHandler(ILogger<OrderFulfilledHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        OrderFulfilledEvent message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.OrderFulfilled(_logger, message.OrderId, message.OrderNumber, message.TotalAmount, context.Metadata.MessageId);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class OrderPlacedV1Handler : IMessageHandler<OrderPlacedEventV1>
{
    private readonly ILogger<OrderPlacedV1Handler> _logger;

    public OrderPlacedV1Handler(ILogger<OrderPlacedV1Handler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        OrderPlacedEventV1 message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.OrderPlacedV1(_logger, message.OrderNumber, message.Amount);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class OrderPlacedV2Handler : IMessageHandler<OrderPlacedEventV2>
{
    private readonly ILogger<OrderPlacedV2Handler> _logger;

    public OrderPlacedV2Handler(ILogger<OrderPlacedV2Handler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        OrderPlacedEventV2 message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.OrderPlacedV2(_logger, message.OrderNumber, message.Currency, message.Channel, context.Metadata.MessageId);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class ProcessPaymentHandler : IMessageHandler<ProcessPaymentCommand>
{
    private readonly ILogger<ProcessPaymentHandler> _logger;

    public ProcessPaymentHandler(ILogger<ProcessPaymentHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        ProcessPaymentCommand message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.ProcessPayment(_logger, message.PaymentId, message.Amount, message.Currency, context.Metadata.MessageId);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class InventoryItemUpdatedHandler : IMessageHandler<InventoryItemUpdatedEvent>
{
    private readonly ILogger<InventoryItemUpdatedHandler> _logger;

    public InventoryItemUpdatedHandler(ILogger<InventoryItemUpdatedHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        InventoryItemUpdatedEvent message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.InventoryUpdated(_logger, message.Sku, message.QuantityAvailable, message.UnitPrice);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class NotificationHandler : IMessageHandler<NotificationMessage>
{
    private readonly ILogger<NotificationHandler> _logger;

    public NotificationHandler(ILogger<NotificationHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        NotificationMessage message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.NotificationHandled(_logger, message.NotificationId, message.Body);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class BatchItemHandler : IMessageHandler<BatchItemMessage>
{
    private readonly ILogger<BatchItemHandler> _logger;

    public BatchItemHandler(ILogger<BatchItemHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        BatchItemMessage message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.BatchItemHandled(_logger, message.ItemId, message.Operation);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class ScheduledReportHandler : IMessageHandler<ScheduledReportMessage>
{
    private readonly ILogger<ScheduledReportHandler> _logger;

    public ScheduledReportHandler(ILogger<ScheduledReportHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        ScheduledReportMessage message, MessageContext context, CancellationToken cancellationToken = default)
    {
        ShowcaseLog.ScheduledReportHandled(_logger, message.ReportId, message.ReportName, message.ScheduledAt);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class ValidateCustomerHandler : IMessageHandler<ValidateCustomerMessage>
{
    private readonly ILogger<ValidateCustomerHandler> _logger;

    public ValidateCustomerHandler(ILogger<ValidateCustomerHandler> logger) => _logger = logger;

    public ValueTask<Result> HandleAsync(
        ValidateCustomerMessage message, MessageContext context, CancellationToken cancellationToken = default)
    {
        if (message.CustomerId == Guid.Empty || string.IsNullOrWhiteSpace(message.Email))
        {
            ShowcaseLog.CustomerValidationFailed(_logger, message.CustomerId);

            return ValueTask.FromResult(Result.Failure(Error.Validation(
                code: "Customer.InvalidData",
                description: "CustomerId cannot be empty and Email must be provided.")));
        }

        ShowcaseLog.CustomerValidationSucceeded(_logger, message.CustomerId, message.Email);

        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class OrderShippedEventHandler : IEventHandler<OrderShippedDomainEvent>
{
    private readonly ILogger<OrderShippedEventHandler> _logger;

    public OrderShippedEventHandler(ILogger<OrderShippedEventHandler> logger) => _logger = logger;

    public ValueTask HandleAsync(
        OrderShippedDomainEvent eventInstance,
        CancellationToken cancellationToken = default)
    {
        ShowcaseLog.OrderShippedEventHandled(_logger, eventInstance.OrderId, eventInstance.TrackingNumber);
        return ValueTask.CompletedTask;
    }
}

public sealed class OrderShippedEnvelopeEventHandler : IEnvelopeEventHandler<OrderShippedDomainEvent>
{
    private readonly ILogger<OrderShippedEnvelopeEventHandler> _logger;

    public OrderShippedEnvelopeEventHandler(ILogger<OrderShippedEnvelopeEventHandler> logger) => _logger = logger;

    public ValueTask HandleAsync(
        IEventEnvelope<OrderShippedDomainEvent> envelope,
        CancellationToken cancellationToken = default)
    {
        ShowcaseLog.OrderShippedEnvelopeHandled(_logger, envelope.Payload.OrderId, envelope.Id.Value);
        return ValueTask.CompletedTask;
    }
}
