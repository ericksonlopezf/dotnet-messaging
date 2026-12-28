// Copyright © Erickson Lopez. MIT License.
using System;
using EricksonLopez.Result;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Specifies configuration options for <see cref="RetryMiddleware"/>.
/// </summary>
public sealed class RetryOptions
{
    /// <summary>
    /// Gets or sets the maximum number of retry attempts before the final attempt is allowed to propagate.
    /// Values less than zero are clamped to zero, meaning no retries occur.
    /// </summary>
    /// <value>The maximum retry count. Defaults to <c>3</c>.</value>
    public int MaxRetries { get; set; } = 3;

    /// <summary>
    /// Gets or sets the base delay applied before the first retry attempt. Subsequent delays are calculated
    /// using an exponential backoff formula with full-jitter randomization.
    /// </summary>
    /// <value>The initial retry backoff delay. Defaults to 100 milliseconds.</value>
    public TimeSpan InitialDelay { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>
    /// Gets or sets the maximum delay cap applied to any retry attempt.
    /// </summary>
    /// <value>The maximum retry delay cap. Defaults to 1 minute.</value>
    public TimeSpan MaxDelay { get; set; } = TimeSpan.FromMinutes(1);

    /// <summary>
    /// Gets or sets an optional time provider override for delay scheduling.
    /// </summary>
    /// <value>The custom <see cref="System.TimeProvider"/>, or <see langword="null"/> to use <see cref="TimeProvider.System"/>. Defaults to <see langword="null"/>.</value>
    /// <remarks>Override this property in tests to control time progression deterministically.</remarks>
    public TimeProvider? TimeProvider { get; set; }

    /// <summary>
    /// Gets or sets an optional predicate to determine whether a failed <see cref="Result"/> should be retried.
    /// </summary>
    /// <value>A predicate evaluating retry eligibility, or <see langword="null"/> to retry all non-successful outcomes. Defaults to <see langword="null"/>.</value>
    public Func<Error, bool>? ShouldRetry { get; set; }
}
