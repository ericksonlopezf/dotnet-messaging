// Copyright © Erickson Lopez. MIT License.
using System.Threading.Channels;

namespace EricksonLopez.Messaging.Transport.InMemory;

/// <summary>
/// Specifies configuration options for the in-memory message transport.
/// </summary>
public sealed class InMemoryTransportOptions
{
    /// <summary>
    /// Gets or sets the capacity limit of the bounded in-memory channels.
    /// </summary>
    /// <value>The channel capacity, in messages. Defaults to <c>10000</c>.</value>
    public int ChannelCapacity { get; set; } = 10000;

    /// <summary>
    /// Gets or sets the behavior when an in-memory channel reaches capacity.
    /// </summary>
    /// <value>The bounded channel full mode. Defaults to <see cref="BoundedChannelFullMode.Wait"/>.</value>
    public BoundedChannelFullMode FullMode { get; set; } = BoundedChannelFullMode.Wait;

    /// <summary>
    /// Gets or sets the maximum number of <c>NackRequeue</c> delivery attempts before an unrouted poison message is dropped.
    /// </summary>
    /// <value>The maximum delivery attempts limit, or <c>0</c> for unbounded redelivery attempts. Defaults to <c>0</c>.</value>
    public int MaxDeliveryAttempts { get; set; }
}
