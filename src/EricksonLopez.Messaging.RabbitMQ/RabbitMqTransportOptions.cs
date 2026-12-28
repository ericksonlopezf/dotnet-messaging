// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Transport.RabbitMQ;

/// <summary>
/// Specifies configuration options for the RabbitMQ transport.
/// </summary>
public sealed class RabbitMqTransportOptions
{
    /// <summary>
    /// Gets or sets the RabbitMQ server host name.
    /// </summary>
    /// <value>A broker host name or IP address. The default value is <c>"localhost"</c>.</value>
    public string HostName { get; set; } = "localhost";

    /// <summary>
    /// Gets or sets the RabbitMQ port number.
    /// </summary>
    /// <value>An AMQP TCP port number. The default value is <c>5672</c>.</value>
    public int Port { get; set; } = 5672;

    /// <summary>
    /// Gets or sets the RabbitMQ virtual host.
    /// </summary>
    /// <value>An AMQP virtual host name. The default value is <c>"/"</c>.</value>
    public string VirtualHost { get; set; } = "/";

    /// <summary>
    /// Gets or sets the AMQP username for broker authentication.
    /// </summary>
    /// <value>An AMQP username. The default value is <c>"guest"</c>.</value>
    public string UserName { get; set; } = "guest";

    /// <summary>
    /// Gets or sets the AMQP password for broker authentication.
    /// </summary>
    /// <value>An AMQP password. The default value is <c>"guest"</c>.</value>
    public string Password { get; set; } = "guest";

    /// <summary>
    /// Gets or sets an optional AMQP URI (<c>amqp://</c> or <c>amqps://</c>) overriding individual host/port settings when specified.
    /// </summary>
    /// <value>An AMQP connection <see cref="System.Uri"/>, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    public Uri? Uri { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether TLS/SSL transport encryption is enabled.
    /// </summary>
    /// <value><see langword="true"/> to enable TLS/SSL; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool UseSsl { get; set; }

    /// <summary>
    /// Gets or sets the TLS server name (SNI) used when <see cref="UseSsl"/> is <see langword="true"/>.
    /// </summary>
    /// <value>An SNI host name, or <see langword="null"/> to default to <see cref="HostName"/>. The default value is <see langword="null"/>.</value>
    public string? SslServerName { get; set; }

    /// <summary>
    /// Gets or sets the default AMQP exchange name for outgoing publish operations.
    /// </summary>
    /// <value>An AMQP exchange name, or <see cref="string.Empty"/> for the default exchange. The default value is <see cref="string.Empty"/>.</value>
    /// <remarks>An empty string routes messages through the AMQP default exchange, delivering directly to a queue whose name matches the routing key.</remarks>
    public string ExchangeName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets a value indicating whether published messages mark <c>DeliveryMode = Persistent</c> so durable queues persist messages to disk.
    /// </summary>
    /// <value><see langword="true"/> for persistent delivery mode; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool PersistentDelivery { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether AMQP publisher confirmations are enabled on publish channels.
    /// </summary>
    /// <value><see langword="true"/> to enable publisher confirmations; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool EnablePublisherConfirms { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether automatic AMQP connection recovery is enabled.
    /// </summary>
    /// <value><see langword="true"/> to enable automatic connection recovery; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool AutomaticRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// Gets or sets a value indicating whether automatic AMQP topology recovery is enabled.
    /// </summary>
    /// <value><see langword="true"/> to enable automatic topology recovery; otherwise, <see langword="false"/>. The default value is <see langword="true"/>.</value>
    public bool TopologyRecoveryEnabled { get; set; } = true;

    /// <summary>
    /// Gets or sets the interval between automatic network recovery attempts.
    /// </summary>
    /// <value>A recovery delay duration. The default value is <c>5</c> seconds.</value>
    public TimeSpan NetworkRecoveryInterval { get; set; } = TimeSpan.FromSeconds(5);
}
