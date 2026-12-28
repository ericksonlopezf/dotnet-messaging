// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Transport.AwsSqs;

internal static partial class AwsSqsLog
{
    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Error,
        Message = "Failed to publish message to AWS SQS queue {QueueUrl}")]
    public static partial void PublishFailed(ILogger logger, Exception exception, string queueUrl);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Error,
        Message = "Failed to publish batch of {Count} messages to AWS SQS queue {QueueUrl}")]
    public static partial void BatchPublishFailed(ILogger logger, Exception exception, int count, string queueUrl);

    [LoggerMessage(
        EventId = 4003,
        Level = LogLevel.Warning,
        Message = "Failed to reset SQS message visibility timeout on NackRequeue for queue {QueueUrl}.")]
    public static partial void VisibilityResetFailed(ILogger logger, Exception exception, string queueUrl);

    [LoggerMessage(
        EventId = 4004,
        Level = LogLevel.Error,
        Message = "Error polling AWS SQS queue {QueueUrl}")]
    public static partial void PollingError(ILogger logger, Exception exception, string queueUrl);
}
