// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Result;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Specifies configuration options for <see cref="CircuitBreakerMiddleware"/>.
/// </summary>
public sealed class CircuitBreakerOptions
{
    /// <summary>
    /// Gets or sets the consecutive failure count threshold required to trip the circuit open.
    /// </summary>
    /// <value>The consecutive failure count threshold. Defaults to <c>5</c>.</value>
    public int FailureThreshold { get; set; } = 5;

    /// <summary>
    /// Gets or sets the observation window within which consecutive failures are counted toward the threshold.
    /// </summary>
    /// <value>The sampling observation duration. Defaults to 30 seconds.</value>
    /// <remarks>
    /// When a new failure is recorded, if the time elapsed since the first consecutive failure in the current
    /// sequence exceeds <see cref="SamplingDuration"/>, the failure counter is reset before incrementing.
    /// This prevents failures that are spread far apart in time from accumulating toward
    /// <see cref="FailureThreshold"/>.
    /// </remarks>
    public TimeSpan SamplingDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the duration the circuit remains open before transitioning to the half-open state.
    /// </summary>
    /// <value>The open-circuit break duration. Defaults to 30 seconds.</value>
    public TimeSpan BreakDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets an optional time provider override for elapsed-time calculations.
    /// </summary>
    /// <value>The custom <see cref="System.TimeProvider"/>, or <see langword="null"/> to use <see cref="TimeProvider.System"/>. Defaults to <see langword="null"/>.</value>
    /// <remarks>Override this property in tests to control time progression deterministically.</remarks>
    public TimeProvider? TimeProvider { get; set; }

    /// <summary>
    /// Gets or sets an optional predicate to determine whether an error should be considered a failure for the circuit breaker.
    /// </summary>
    /// <value>A predicate evaluating failure eligibility, or <see langword="null"/> to treat all <see cref="Result"/> failures as circuit failures. Defaults to <see langword="null"/>.</value>
    public Func<Error, bool>? FailureFilter { get; set; }
}
