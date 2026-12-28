// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Messaging.Transport;

namespace EricksonLopez.Messaging.Dispatch;

/// <summary>
/// Provides configuration options for <see cref="MessageConsumer"/> execution.
/// </summary>
public sealed class MessageConsumerOptions
{
    /// <summary>
    /// Gets or sets the acknowledgement outcome to return when message dispatch fails functionally and no
    /// <see cref="EricksonLopez.Messaging.Contracts.IDeadLetterQueue"/> is registered.
    /// </summary>
    /// <value>
    /// Defaults to <see cref="TransportAckResult.NackRequeue"/> to ensure at-least-once delivery and prevent silent message loss.
    /// When using physical brokers with native dead-letter queues, set this to <see cref="TransportAckResult.DeadLetter"/>.
    /// Set this to <see cref="TransportAckResult.Ack"/> only if silent discard of failed unrouted messages is explicitly desired.
    /// </value>
    public TransportAckResult UnhandledFailureAckResult { get; set; } = TransportAckResult.NackRequeue;

    /// <summary>
    /// Gets or sets an optional acknowledgement override for deterministic non-retryable validation or contract errors
    /// (<see cref="EricksonLopez.Result.ErrorType.Validation"/> or <see cref="EricksonLopez.Result.ErrorType.NotFound"/>)
    /// when no <see cref="EricksonLopez.Messaging.Contracts.IDeadLetterQueue"/> is registered.
    /// </summary>
    /// <value>
    /// The override acknowledgement outcome, or <see langword="null"/> to fall back to <see cref="UnhandledFailureAckResult"/>. Defaults to <see langword="null"/>.
    /// </value>
    public TransportAckResult? NonRetryableFailureAckResult { get; set; }

    /// <summary>
    /// Gets or sets an optional predicate determining whether a functional failure <see cref="EricksonLopez.Result.Error"/>
    /// is eligible for archiving into a registered <see cref="EricksonLopez.Messaging.Contracts.IDeadLetterQueue"/>.
    /// </summary>
    /// <value>
    /// A predicate evaluating whether the error should be dead-lettered, or <see langword="null"/> to forward all unhandled functional failures
    /// (excluding shutdown cancellations, circuit-breaker open guards, and in-flight deduplication conflicts). Defaults to <see langword="null"/>.
    /// When the predicate returns <see langword="false"/> (for example, for transient infrastructure errors), the message falls back
    /// to <see cref="UnhandledFailureAckResult"/>.
    /// </value>
    public Func<EricksonLopez.Result.Error, bool>? ShouldDeadLetter { get; set; }

    /// <summary>
    /// Gets or sets the acknowledgement outcome returned to the underlying broker transport after a failed message has been
    /// durably archived into a registered <see cref="EricksonLopez.Messaging.Contracts.IDeadLetterQueue"/>.
    /// </summary>
    /// <value>
    /// Defaults to <see cref="TransportAckResult.Ack"/> so the source message is removed cleanly without being duplicated
    /// into a second native broker dead-letter queue or redelivered endlessly on transports without native dead-lettering.
    /// </value>
    public TransportAckResult CustomDeadLetterAckResult { get; set; } = TransportAckResult.Ack;

    /// <summary>
    /// Gets or sets the maximum number of concurrent message handlers executing simultaneously.
    /// </summary>
    /// <value>
    /// The maximum concurrency limit. Defaults to <c>Math.Max(1, Environment.ProcessorCount * 2)</c>.
    /// </value>
    public int MaxConcurrency { get; set; } = Math.Max(1, Environment.ProcessorCount * 2);

    /// <summary>
    /// Gets or sets the number of messages to prefetch from the underlying transport.
    /// </summary>
    /// <value>
    /// The prefetch count, in messages. Defaults to <c>20</c>.
    /// </value>
    public int PrefetchCount { get; set; } = 20;
}
