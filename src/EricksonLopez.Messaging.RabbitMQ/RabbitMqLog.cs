// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Transport.RabbitMQ;

internal static partial class RabbitMqLog
{
    [LoggerMessage(
        EventId = 7001,
        Level = LogLevel.Error,
        Message = "Failed to publish message to RabbitMQ destination '{Destination}'")]
    public static partial void PublishFailed(ILogger logger, Exception exception, string destination);

    [LoggerMessage(
        EventId = 7002,
        Level = LogLevel.Warning,
        Message = "RabbitMQ consumer channel closed before acknowledging delivery tag {DeliveryTag}.")]
    public static partial void ChannelClosedBeforeAck(ILogger logger, Exception exception, ulong deliveryTag);

    [LoggerMessage(
        EventId = 7003,
        Level = LogLevel.Error,
        Message = "Failed to subscribe to RabbitMQ queue '{Destination}'")]
    public static partial void SubscribeFailed(ILogger logger, Exception exception, string destination);
}
