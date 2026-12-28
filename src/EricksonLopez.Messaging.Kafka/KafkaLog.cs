// Copyright © Erickson Lopez. MIT License.
using System;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace EricksonLopez.Messaging.Transport.Kafka;

internal static partial class KafkaLog
{
    [LoggerMessage(
        EventId = 6001,
        Level = LogLevel.Error,
        Message = "Failed to publish message to Kafka topic {Topic}")]
    public static partial void PublishFailed(ILogger logger, Exception exception, string topic);

    [LoggerMessage(
        EventId = 6002,
        Level = LogLevel.Warning,
        Message = "Kafka offset commit failed on topic '{Topic}' (partition may have rebalanced).")]
    public static partial void OffsetCommitFailed(ILogger logger, Exception exception, string topic);

    [LoggerMessage(
        EventId = 6003,
        Level = LogLevel.Warning,
        Message = "Kafka offset seek failed on topic '{Topic}' after NackRequeue.")]
    public static partial void OffsetSeekFailed(ILogger logger, Exception exception, string topic);

    [LoggerMessage(
        EventId = 6004,
        Level = LogLevel.Error,
        Message = "Kafka PartitionOffsetTracker force-bridged unacknowledged offset range [{GapStart}..{GapEnd}] on {TopicPartition} due to overflow policy.")]
    public static partial void OffsetGapBridged(
        ILogger logger,
        long gapStart,
        long gapEnd,
        TopicPartition topicPartition);

    [LoggerMessage(
        EventId = 6005,
        Level = LogLevel.Warning,
        Message = "Kafka concurrent offset commit failed for {TopicPartition}@{Offset}.")]
    public static partial void ConcurrentOffsetCommitFailed(
        ILogger logger,
        Exception exception,
        TopicPartition topicPartition,
        long offset);

    [LoggerMessage(
        EventId = 6006,
        Level = LogLevel.Error,
        Message = "Error processing Kafka stream on topic {Topic}")]
    public static partial void StreamProcessingError(ILogger logger, Exception exception, string topic);
}
