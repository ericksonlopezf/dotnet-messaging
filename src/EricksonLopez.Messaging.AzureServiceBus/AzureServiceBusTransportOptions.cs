// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Transport.AzureServiceBus;

/// <summary>
/// Specifies configuration options for the Azure Service Bus transport.
/// </summary>
public sealed class AzureServiceBusTransportOptions
{
    /// <summary>
    /// Gets or sets the Azure Service Bus connection string for shared access signature authentication.
    /// </summary>
    /// <value>A Service Bus connection string, or <see cref="string.Empty"/> when unset. The default value is <see cref="string.Empty"/>.</value>
    /// <remarks>Mutually exclusive with <see cref="FullyQualifiedNamespace"/>. When both are set, the connection string takes precedence.</remarks>
    public string ConnectionString { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the fully-qualified namespace (e.g., <c>mynamespace.servicebus.windows.net</c>) for token credential authentication.
    /// </summary>
    /// <value>A Service Bus namespace host name, or <see cref="string.Empty"/> when unset. The default value is <see cref="string.Empty"/>.</value>
    /// <remarks>Use this property together with <see cref="Credential"/> when authenticating via managed identity or a custom credential. Ignored when <see cref="ConnectionString"/> is set.</remarks>
    public string FullyQualifiedNamespace { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the explicit token credential for authentication when using <see cref="FullyQualifiedNamespace"/>.
    /// </summary>
    /// <value>A <see cref="global::Azure.Core.TokenCredential"/> instance, or <see langword="null"/> to fall back to <c>DefaultAzureCredential</c>. The default value is <see langword="null"/>.</value>
    public global::Azure.Core.TokenCredential? Credential { get; set; }

    /// <summary>
    /// Gets or sets an optional default topic subscription name used when subscribing to Azure Service Bus topics.
    /// </summary>
    /// <value>A subscription name, or <see langword="null"/>. The default value is <see langword="null"/>.</value>
    /// <remarks>
    /// Alternatively, destinations may use the <c>"{topicName}/Subscriptions/{subscriptionName}"</c> path convention.
    /// </remarks>
    public string? SubscriptionName { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether outgoing messages with a <c>PartitionKey</c> also populate <c>ServiceBusMessage.SessionId</c>
    /// for queues and subscriptions configured with <c>RequiresSession = true</c>.
    /// </summary>
    /// <value><see langword="true"/> to populate <c>SessionId</c> from <c>PartitionKey</c>; otherwise, <see langword="false"/>. The default value is <see langword="false"/>.</value>
    public bool UseSessions { get; set; }

    /// <summary>
    /// Gets or sets the maximum duration for automatic message lock renewal on active processors.
    /// </summary>
    /// <value>A duration specifying the lock renewal ceiling. The default value is <c>5</c> minutes.</value>
    public TimeSpan MaxAutoLockRenewalDuration { get; set; } = TimeSpan.FromMinutes(5);
}
