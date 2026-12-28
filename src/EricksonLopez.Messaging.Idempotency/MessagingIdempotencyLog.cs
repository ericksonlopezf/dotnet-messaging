// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Idempotency;

internal static partial class MessagingIdempotencyLog
{
    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Warning,
        Message = "Failed to release idempotency claim for message '{MessageId}'.")]
    public static partial void FailedToReleaseClaim(
        ILogger logger,
        Exception exception,
        string messageId);

    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Warning,
        Message = "Failed to mark idempotency claim completed for message '{MessageId}'.")]
    public static partial void FailedToMarkClaimCompleted(
        ILogger logger,
        Exception exception,
        string messageId);
}
