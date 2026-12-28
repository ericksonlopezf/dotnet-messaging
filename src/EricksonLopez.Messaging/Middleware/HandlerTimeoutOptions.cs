// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Specifies configuration options for <see cref="HandlerTimeoutMiddleware"/>.
/// </summary>
public sealed class HandlerTimeoutOptions
{
    /// <summary>
    /// Gets or sets the maximum execution duration allowed for message processing before cancelling the operation.
    /// </summary>
    /// <value>The execution timeout duration. Defaults to 30 seconds.</value>
    /// <remarks>Must be a positive, finite duration when set explicitly via <c>MessagingOptionsBuilder.AddHandlerTimeout(TimeSpan)</c>.</remarks>
    public TimeSpan Timeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets an optional time provider override for timeout cancellation scheduling.
    /// </summary>
    /// <value>The custom <see cref="System.TimeProvider"/>, or <see langword="null"/> to use <see cref="TimeProvider.System"/>. Defaults to <see langword="null"/>.</value>
    /// <remarks>Override this property in tests to control time progression deterministically.</remarks>
    public TimeProvider? TimeProvider { get; set; }
}
