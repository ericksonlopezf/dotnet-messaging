// Copyright © Erickson Lopez. MIT License.
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Runtime.CompilerServices;
using System.Threading;

namespace EricksonLopez.Messaging.Diagnostics;

/// <summary>
/// Provides canonical OpenTelemetry <see cref="ActivitySource"/> and <see cref="Meter"/> instances for distributed messaging diagnostics.
/// </summary>
public static class MessagingDiagnostics
{
    /// <summary>
    /// Gets the canonical identifier name for OpenTelemetry activity tracing.
    /// </summary>
    public const string ActivitySourceName = "EricksonLopez.Messaging";

    /// <summary>
    /// Gets the canonical identifier name for OpenTelemetry metrics collection.
    /// </summary>
    public const string MeterName = "EricksonLopez.Messaging";

    /// <summary>
    /// Gets the messaging framework version tag.
    /// </summary>
    public const string Version = "3.0.0";

    /// <summary>
    /// Gets the standard OpenTelemetry dimensional tag for message type classification.
    /// </summary>
    public const string TagMessageType = "messaging.message.type";

    /// <summary>
    /// Gets the bounded fallback tag value applied when an incoming wire message carries an unregistered or malformed message type identifier.
    /// </summary>
    public const string UnknownMessageTypeTag = "_unknown";

    /// <summary>
    /// Gets the shared <see cref="ActivitySource"/> for distributed tracing across messaging operations.
    /// </summary>
    public static readonly ActivitySource ActivitySource = new(ActivitySourceName, Version);

    /// <summary>
    /// Gets the shared <see cref="Meter"/> for publishing messaging operational metrics.
    /// </summary>
    public static readonly Meter Meter = new(MeterName, Version);

    /// <summary>
    /// Gets the counter instrument recording the total number of published messages.
    /// </summary>
    public static readonly Counter<long> MessagesPublished =
        Meter.CreateCounter<long>("messaging.publish.messages", "messages", "Total count of messages published.");

    /// <summary>
    /// Gets the counter instrument recording the total number of failed message publish attempts.
    /// </summary>
    public static readonly Counter<long> MessagesPublishFailed =
        Meter.CreateCounter<long>("messaging.publish.failed.messages", "messages", "Total count of failed message publish attempts.");

    /// <summary>
    /// Gets the counter instrument recording the total number of received messages.
    /// </summary>
    public static readonly Counter<long> MessagesReceived =
        Meter.CreateCounter<long>("messaging.receive.messages", "messages", "Total count of messages received.");

    /// <summary>
    /// Gets the counter instrument recording the total number of failed message processing attempts.
    /// </summary>
    public static readonly Counter<long> MessagesFailed =
        Meter.CreateCounter<long>("messaging.failed.messages", "messages", "Total count of failed message processing attempts.");

    /// <summary>
    /// Gets the counter instrument recording the total number of duplicate messages detected and skipped.
    /// </summary>
    public static readonly Counter<long> MessagesDeduplicated =
        Meter.CreateCounter<long>("messaging.deduplicated.messages", "messages", "Total count of duplicate messages detected and skipped.");

    /// <summary>
    /// Gets the counter instrument recording the total number of messages forwarded to a dead-letter queue.
    /// </summary>
    public static readonly Counter<long> MessagesDeadLettered =
        Meter.CreateCounter<long>("messaging.dead_letter.messages", "messages", "Total count of messages forwarded to a dead-letter queue.");

    /// <summary>
    /// Gets the histogram instrument tracking message processing latency in milliseconds.
    /// </summary>
    public static readonly Histogram<double> ProcessingDuration =
        Meter.CreateHistogram<double>("messaging.process.duration", "ms", "Processing duration of messages in milliseconds.");

    private static int InFlightInternalCount;

    /// <summary>
    /// Gets the current number of in-flight messages being processed across all consumer instances.
    /// </summary>
    public static int InFlightCount => Volatile.Read(ref InFlightInternalCount);

    /// <summary>
    /// Gets the observable up-down counter tracking active in-flight messages being processed.
    /// </summary>
    public static readonly ObservableUpDownCounter<int> InFlightMessages =
        Meter.CreateObservableUpDownCounter<int>(
            "messaging.in_flight.messages",
            () => Volatile.Read(ref InFlightInternalCount),
            "messages",
            "Current number of in-flight messages being processed across consumers.");

    /// <summary>
    /// Increments the total count of active in-flight messages.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void IncrementInFlight() => Interlocked.Increment(ref InFlightInternalCount);

    /// <summary>
    /// Decrements the total count of active in-flight messages.
    /// </summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static void DecrementInFlight() => Interlocked.Decrement(ref InFlightInternalCount);

    /// <summary>
    /// Creates a stack-allocated <see cref="TagList"/> containing the standard message type dimension.
    /// </summary>
    /// <param name="messageType">The message type name to associate with the metric.</param>
    /// <returns>A stack-allocated <see cref="TagList"/> with 0 heap allocation.</returns>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public static TagList CreateMessageTypeTags(string messageType) =>
        new() { { TagMessageType, string.IsNullOrWhiteSpace(messageType) ? UnknownMessageTypeTag : messageType } };
}
