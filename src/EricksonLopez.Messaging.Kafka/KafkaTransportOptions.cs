// Copyright © Erickson Lopez. MIT License.
using Confluent.Kafka;

namespace EricksonLopez.Messaging.Transport.Kafka;

/// <summary>
/// Specifies configuration options for the Apache Kafka transport.
/// </summary>
public sealed class KafkaTransportOptions
{
    /// <summary>
    /// Gets or sets the comma-delimited list of initial broker host and port addresses.
    /// </summary>
    /// <value>A comma-separated list of <c>host:port</c> endpoints. The default value is <c>"localhost:9092"</c>.</value>
    public string BootstrapServers { get; set; } = "localhost:9092";

    /// <summary>
    /// Gets or sets the consumer group identifier.
    /// </summary>
    /// <value>A Kafka consumer group identifier. The default value is <c>"ericksonlopez-messaging-group"</c>.</value>
    public string GroupId { get; set; } = "ericksonlopez-messaging-group";

    /// <summary>
    /// Gets or sets the client identifier for broker logging and metrics.
    /// </summary>
    /// <value>An optional client identifier string, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? ClientId { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether Kafka offset commits are performed automatically after each message is received.
    /// </summary>
    /// <value><see langword="true"/> for automatic background commits; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    /// <remarks>When <see langword="false"/>, offsets are committed manually only after the handler returns <see cref="EricksonLopez.Messaging.Transport.TransportAckResult.Ack"/>.</remarks>
    public bool EnableAutoCommit { get; set; }

    /// <summary>
    /// Gets or sets the offset reset policy applied when no initial offset exists for the consumer group.
    /// </summary>
    /// <value>An <see cref="AutoOffsetReset"/> policy. The default value is <see cref="AutoOffsetReset.Earliest"/>.</value>
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;

    /// <summary>
    /// Gets or sets the optional producer acknowledgment quorum (<c>All</c>, <c>Leader</c>, or <c>None</c>).
    /// </summary>
    /// <value>An <see cref="Acks"/> policy, or <see langword="null"/> to use the Kafka client default. The default value is <see langword="null"/>.</value>
    public Acks? Acks { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether idempotent Kafka production is explicitly enabled.
    /// </summary>
    /// <value><see langword="true"/> or <see langword="false"/> to override the client setting, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public bool? EnableIdempotence { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="PersistenceStatus.PossiblyPersisted"/> should be rejected as a publish failure.
    /// </summary>
    /// <value><see langword="true"/> to treat <c>PossiblyPersisted</c> as failure; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool RejectPossiblyPersisted { get; set; }

    /// <summary>
    /// Gets or sets the maximum number of out-of-order completed offsets tracked per partition.
    /// </summary>
    /// <value>A positive offset buffer size per partition. The default value is <c>1000</c> offsets.</value>
    public int MaxPendingOffsetsPerPartition { get; set; } = 1000;

    /// <summary>
    /// Gets or sets a value indicating whether <c>PartitionOffsetTracker</c> is permitted to force-bridge failed offset gaps
    /// when completed out-of-order offsets exceed <see cref="MaxPendingOffsetsPerPartition"/>.
    /// </summary>
    /// <value><see langword="true"/> to allow gap bridging on overflow; <see langword="false"/> to strictly preserve at-least-once delivery. The default value is <see langword="false"/>.</value>
    public bool AllowOffsetGapBridgingOnOverflow { get; set; }

    /// <summary>
    /// Gets or sets the optional transport security protocol (<c>Plaintext</c>, <c>Ssl</c>, <c>SaslPlaintext</c>, or <c>SaslSsl</c>).
    /// </summary>
    /// <value>A <see cref="Confluent.Kafka.SecurityProtocol"/> value, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public SecurityProtocol? SecurityProtocol { get; set; }

    /// <summary>
    /// Gets or sets the optional SASL authentication mechanism.
    /// </summary>
    /// <value>A <see cref="Confluent.Kafka.SaslMechanism"/> value, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public SaslMechanism? SaslMechanism { get; set; }

    /// <summary>
    /// Gets or sets the optional SASL username.
    /// </summary>
    /// <value>A SASL username string, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? SaslUsername { get; set; }

    /// <summary>
    /// Gets or sets the optional SASL password.
    /// </summary>
    /// <value>A SASL password string, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? SaslPassword { get; set; }

    /// <summary>
    /// Gets or sets the optional path to the CA certificate file for TLS broker verification.
    /// </summary>
    /// <value>A file path to a PEM CA bundle, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public string? SslCaLocation { get; set; }
}
