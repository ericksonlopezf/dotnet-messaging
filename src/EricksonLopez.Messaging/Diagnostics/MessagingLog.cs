// Copyright © Erickson Lopez. MIT License.
using System;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Diagnostics;

internal static partial class MessagingLog
{
    [LoggerMessage(
        EventId = 3001,
        Level = LogLevel.Information,
        Message = "Consumer subscribed to destination: {Destination}")]
    public static partial void ConsumerSubscribed(ILogger logger, string destination);

    [LoggerMessage(
        EventId = 3002,
        Level = LogLevel.Information,
        Message = "Consumer stopped accepting new messages.")]
    public static partial void ConsumerStoppedAccepting(ILogger logger);

    [LoggerMessage(
        EventId = 3003,
        Level = LogLevel.Information,
        Message = "Draining in-flight messages...")]
    public static partial void DrainingInFlight(ILogger logger);

    [LoggerMessage(
        EventId = 3004,
        Level = LogLevel.Information,
        Message = "In-flight messages successfully drained.")]
    public static partial void InFlightDrained(ILogger logger);

    [LoggerMessage(
        EventId = 3005,
        Level = LogLevel.Information,
        Message = "Message processing cancelled during shutdown for {MessageType}")]
    public static partial void MessageProcessingCancelled(ILogger logger, string? messageType);

    [LoggerMessage(
        EventId = 3006,
        Level = LogLevel.Warning,
        Message = "Transient concurrency or circuit-breaker guard [{ErrorCode}] deferred message '{MessageId}' for redelivery without dead-lettering.")]
    public static partial void TransientGuardDeferred(ILogger logger, string errorCode, string messageId);

    [LoggerMessage(
        EventId = 3007,
        Level = LogLevel.Warning,
        Message = "Message processing returned failure: {Error}")]
    public static partial void MessageProcessingFailed(ILogger logger, string error);

    [LoggerMessage(
        EventId = 3008,
        Level = LogLevel.Error,
        Message = "Failed to forward failed message '{MessageId}' to dead-letter queue: [{ErrorCode}] {ErrorDescription}")]
    public static partial void DeadLetterForwardFailed(ILogger logger, string messageId, string errorCode, string errorDescription);

    [LoggerMessage(
        EventId = 3009,
        Level = LogLevel.Error,
        Message = "Failed to forward failed message '{MessageId}' to dead-letter queue")]
    public static partial void DeadLetterForwardException(ILogger logger, Exception exception, string messageId);

    [LoggerMessage(
        EventId = 3010,
        Level = LogLevel.Warning,
        Message = "No IDeadLetterQueue registered. Message '{MessageId}' of type '{MessageType}' failed and is being acknowledged (dropped) per UnhandledFailureAckResult=Ack configuration.")]
    public static partial void NoDlqAckFallback(ILogger logger, string messageId, string? messageType);

    [LoggerMessage(
        EventId = 3011,
        Level = LogLevel.Warning,
        Message = "No IDeadLetterQueue registered. Message '{MessageId}' of type '{MessageType}' failed and is being negatively acknowledged (requeued) per UnhandledFailureAckResult=NackRequeue configuration.")]
    public static partial void NoDlqNackRequeueFallback(ILogger logger, string messageId, string? messageType);

    [LoggerMessage(
        EventId = 3012,
        Level = LogLevel.Error,
        Message = "Unhandled exception during message dispatch for {MessageType}")]
    public static partial void UnhandledDispatchException(ILogger logger, Exception exception, string? messageType);

    [LoggerMessage(
        EventId = 3101,
        Level = LogLevel.Information,
        Message = "Starting MessagingConsumerHostedService...")]
    public static partial void HostedServiceStarting(ILogger logger);

    [LoggerMessage(
        EventId = 3102,
        Level = LogLevel.Information,
        Message = "Stopping MessagingConsumerHostedService...")]
    public static partial void HostedServiceStopping(ILogger logger);

    [LoggerMessage(
        EventId = 3201,
        Level = LogLevel.Information,
        Message = "Circuit breaker transitioned from OPEN to HALF-OPEN.")]
    public static partial void CircuitBreakerHalfOpen(ILogger logger);

    [LoggerMessage(
        EventId = 3202,
        Level = LogLevel.Information,
        Message = "Circuit breaker recovered: transitioned from HALF-OPEN to CLOSED.")]
    public static partial void CircuitBreakerClosed(ILogger logger);

    [LoggerMessage(
        EventId = 3203,
        Level = LogLevel.Warning,
        Message = "Circuit breaker TRIPPED OPEN. Failure threshold breached ({Failures} consecutive failures within {Window}).")]
    public static partial void CircuitBreakerOpened(ILogger logger, int failures, TimeSpan window);

    [LoggerMessage(
        EventId = 3301,
        Level = LogLevel.Warning,
        Message = "Message processing timed out after {TimeoutMs}ms for message '{MessageId}'")]
    public static partial void HandlerTimedOut(ILogger logger, Exception exception, double timeoutMs, string messageId);

    [LoggerMessage(
        EventId = 3401,
        Level = LogLevel.Information,
        Message = "Processing message {MessageType} [Id: {MessageId}, CorrelationId: {CorrelationId}]")]
    public static partial void ProcessingMessage(ILogger logger, string? messageType, string messageId, string? correlationId);

    [LoggerMessage(
        EventId = 3402,
        Level = LogLevel.Information,
        Message = "Successfully processed message {MessageType} [Id: {MessageId}] in {ElapsedMilliseconds:F2}ms")]
    public static partial void ProcessedMessageSuccess(ILogger logger, string? messageType, string messageId, double elapsedMilliseconds);

    [LoggerMessage(
        EventId = 3403,
        Level = LogLevel.Warning,
        Message = "Business failure processing message {MessageType} [Id: {MessageId}]: {ErrorCode} - {ErrorDescription}")]
    public static partial void ProcessedMessageFailure(ILogger logger, string? messageType, string messageId, string errorCode, string errorDescription);

    [LoggerMessage(
        EventId = 3404,
        Level = LogLevel.Error,
        Message = "Unhandled exception processing message {MessageType} [Id: {MessageId}] after {ElapsedMilliseconds:F2}ms")]
    public static partial void ProcessedMessageException(ILogger logger, Exception exception, string? messageType, string messageId, double elapsedMilliseconds);

    [LoggerMessage(
        EventId = 3501,
        Level = LogLevel.Information,
        Message = "Duplicate message '{MessageId}' of type '{MessageType}' detected. Suppressing duplicate execution.")]
    public static partial void DuplicateMessageSuppressed(ILogger logger, string messageId, string? messageType);

    [LoggerMessage(
        EventId = 3502,
        Level = LogLevel.Warning,
        Message = "In-flight duplicate delivery of message '{MessageId}' ('{MessageType}') detected while primary execution is still active. Deferring acknowledgment.")]
    public static partial void InFlightDuplicateDeferred(ILogger logger, string messageId, string? messageType);

    [LoggerMessage(
        EventId = 3601,
        Level = LogLevel.Debug,
        Message = "Upcasted message '{MessageId}' from '{SourceType}' to '{TargetType}'")]
    public static partial void MessageUpcasted(ILogger logger, string messageId, string sourceType, string targetType);

    [LoggerMessage(
        EventId = 3602,
        Level = LogLevel.Error,
        Message = "Failed to upcast message '{MessageId}' of type '{SourceType}'")]
    public static partial void MessageUpcastFailed(ILogger logger, Exception exception, string messageId, string sourceType);

    [LoggerMessage(
        EventId = 3701,
        Level = LogLevel.Error,
        Message = "Error during deferred delivery of message '{MessageId}' to '{Destination}'")]
    public static partial void DeferredDeliveryError(ILogger logger, Exception exception, string messageId, string destination);

    [LoggerMessage(
        EventId = 3702,
        Level = LogLevel.Warning,
        Message = "In-memory message '{MessageId}' exceeded maximum delivery attempts ({MaxDeliveryAttempts}) and was dropped.")]
    public static partial void InMemoryMaxDeliveryAttemptsExceeded(ILogger logger, string messageId, int maxDeliveryAttempts);

    [LoggerMessage(
        EventId = 3703,
        Level = LogLevel.Error,
        Message = "Unexpected error processing in-memory message '{MessageId}'")]
    public static partial void InMemoryProcessingError(ILogger logger, Exception exception, string messageId);

    [LoggerMessage(
        EventId = 3704,
        Level = LogLevel.Error,
        Message = "Unexpected error while asynchronously requeuing in-memory message '{MessageId}'")]
    public static partial void InMemoryAsyncRequeueError(ILogger logger, Exception exception, string messageId);

    [LoggerMessage(
        EventId = 3705,
        Level = LogLevel.Debug,
        Message = "No active subscribers for destination '{Destination}'. Message '{MessageId}' published as unrouted.")]
    public static partial void NoSubscribersForMessage(ILogger logger, string destination, string messageId);

    [LoggerMessage(
        EventId = 3706,
        Level = LogLevel.Debug,
        Message = "No active subscribers for destination '{Destination}'. Batch of {Count} messages published as unrouted.")]
    public static partial void NoSubscribersForBatch(ILogger logger, string destination, int count);
}
