// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Messaging.Transport;
using global::Azure.Messaging.ServiceBus;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Transport.AzureServiceBus;

internal static partial class AzureServiceBusLog
{
    [LoggerMessage(
        EventId = 5001,
        Level = LogLevel.Error,
        Message = "Failed to publish message to Azure Service Bus destination '{Destination}'")]
    public static partial void PublishFailed(ILogger logger, Exception exception, string destination);

    [LoggerMessage(
        EventId = 5002,
        Level = LogLevel.Error,
        Message = "Failed to publish batch of {Count} messages to Azure Service Bus destination '{Destination}'")]
    public static partial void BatchPublishFailed(ILogger logger, Exception exception, int count, string destination);

    [LoggerMessage(
        EventId = 5003,
        Level = LogLevel.Error,
        Message = "Failed to defer message to Azure Service Bus destination '{Destination}'")]
    public static partial void DeferFailed(ILogger logger, Exception exception, string destination);

    [LoggerMessage(
        EventId = 5004,
        Level = LogLevel.Warning,
        Message = "Azure Service Bus PeekLock expired before settling message '{MessageId}' on '{Destination}' (outcome: {AckResult}).")]
    public static partial void PeekLockExpired(
        ILogger logger,
        Exception exception,
        string messageId,
        string destination,
        TransportAckResult ackResult);

    [LoggerMessage(
        EventId = 5005,
        Level = LogLevel.Error,
        Message = "Azure Service Bus processor error for destination '{Destination}': {ErrorSource}")]
    public static partial void ProcessorError(
        ILogger logger,
        Exception exception,
        string destination,
        ServiceBusErrorSource errorSource);

    [LoggerMessage(
        EventId = 5006,
        Level = LogLevel.Error,
        Message = "Failed to subscribe to Azure Service Bus destination '{Destination}'")]
    public static partial void SubscribeFailed(ILogger logger, Exception exception, string destination);
}
