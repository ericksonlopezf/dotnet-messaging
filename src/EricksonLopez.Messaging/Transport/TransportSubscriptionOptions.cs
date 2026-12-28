// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Transport;

/// <summary>
/// Specifies configuration options for a transport subscription.
/// </summary>
public sealed class TransportSubscriptionOptions
{
    /// <summary>
    /// Gets or sets the maximum number of concurrent message executions allowed.
    /// </summary>
    /// <value>The maximum concurrency limit. Defaults to <c>1</c>.</value>
    public int MaxConcurrency { get; set; } = 1;

    /// <summary>
    /// Gets or sets the number of messages to prefetch from the broker before processing begins.
    /// </summary>
    /// <value>The prefetch count, in messages. Defaults to <c>10</c>.</value>
    public int PrefetchCount { get; set; } = 10;

    /// <summary>
    /// Gets or sets the consumer group identifier or queue name used to coordinate competing consumers.
    /// </summary>
    /// <value>The consumer group or queue identifier, or <see langword="null"/> if not configured. Defaults to <see langword="null"/>.</value>
    public string? ConsumerGroup { get; set; }
}
