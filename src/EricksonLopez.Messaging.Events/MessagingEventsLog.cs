// Copyright © Erickson Lopez. MIT License.
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Events;

internal static partial class MessagingEventsLog
{
    [LoggerMessage(
        EventId = 2001,
        Level = LogLevel.Error,
        Message = "Failed to publish event '{EventType}' ('{EventId}') via messaging publisher. ErrorCode: '{ErrorCode}', Description: '{ErrorDescription}'.")]
    public static partial void PublishFailed(
        ILogger logger,
        string eventType,
        EricksonLopez.Events.Identifiers.EventId eventId,
        string errorCode,
        string errorDescription);
}
