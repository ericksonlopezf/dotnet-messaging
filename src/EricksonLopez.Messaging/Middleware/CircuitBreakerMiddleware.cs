// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Middleware;

using EricksonLopez.Result;

/// <summary>
/// Provides circuit breaker resilience middleware to halt message processing when failure thresholds are breached.
/// </summary>
/// <remarks>
/// <para>
/// Implements a three-state machine: <c>Closed</c> (normal), <c>Open</c> (fast-fail), and <c>HalfOpen</c> (recovery probe).
/// </para>
/// <para>
/// Failures are counted within a sliding observation window defined by <see cref="CircuitBreakerOptions.SamplingDuration"/>.
/// If the time elapsed since the first recorded consecutive failure exceeds <see cref="CircuitBreakerOptions.SamplingDuration"/>,
/// the failure counter is reset before counting the new failure, preventing stale failures from accumulating across
/// long idle periods. A successful execution always resets the failure counter to zero.
/// </para>
/// </remarks>
public sealed class CircuitBreakerMiddleware : IMessageMiddleware
{
    private readonly CircuitBreakerOptions _options;
    private readonly ILogger<CircuitBreakerMiddleware> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly Lock _lock = new();

    private enum State
    {
        Closed,
        Open,
        HalfOpen
    }

    private volatile State _state = State.Closed;
    private int _consecutiveFailures;
    private long _openedTimestamp;
    private long _firstFailureTimestamp;
    private bool _halfOpenProbeInFlight;

    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerMiddleware"/> class with the specified options and logger.
    /// </summary>
    /// <param name="options">The circuit breaker configuration options.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    public CircuitBreakerMiddleware(
        IOptions<CircuitBreakerOptions>? options = null,
        ILogger<CircuitBreakerMiddleware>? logger = null)
    {
        _options = options?.Value ?? new CircuitBreakerOptions();
        _logger = logger ?? NullLogger<CircuitBreakerMiddleware>.Instance;
        _timeProvider = _options.TimeProvider ?? TimeProvider.System;
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="CircuitBreakerMiddleware"/> class with explicit options.
    /// </summary>
    /// <param name="options">The circuit breaker configuration options.</param>
    /// <param name="logger">The logger instance, if specified.</param>
    public CircuitBreakerMiddleware(
        CircuitBreakerOptions options,
        ILogger<CircuitBreakerMiddleware>? logger = null)
        : this(Options.Create(options), logger)
    {
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="next"/> is <see langword="null"/>.</exception>
    public async ValueTask<Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        cancellationToken.ThrowIfCancellationRequested();

        bool isProbe = false;
        if (_state != State.Closed)
        {
            lock (_lock)
            {
                if (_state == State.Open)
                {
                    var elapsed = _timeProvider.GetElapsedTime(_openedTimestamp);
                    if (elapsed >= _options.BreakDuration)
                    {
                        _state = State.HalfOpen;
                        MessagingLog.CircuitBreakerHalfOpen(_logger);
                    }
                    else
                    {
                        return Result.Failure(Error.Failure(
                            code: "Messaging.CircuitBreaker.Open",
                            description: "Circuit breaker is OPEN. Message processing is temporarily halted."));
                    }
                }

                if (_state == State.HalfOpen)
                {
                    if (_halfOpenProbeInFlight)
                    {
                        return Result.Failure(Error.Failure(
                            code: "Messaging.CircuitBreaker.Open",
                            description: "Circuit breaker is HALF-OPEN. Probe execution is currently in flight."));
                    }

                    _halfOpenProbeInFlight = true;
                    isProbe = true;
                }
            }
        }

        Result result;
        try
        {
            result = await next(context, cancellationToken).ConfigureAwait(false);
            if (result.IsSuccess)
            {
                RecordSuccess();
            }
            else if (_options.FailureFilter is null || _options.FailureFilter(result.Error))
            {
                RecordFailure();
            }
            else if (isProbe)
            {
                // A non-infrastructure filtered error (e.g., domain validation) indicates the downstream dependency responded.
                RecordSuccess();
            }
        }
        catch (Exception) when (!cancellationToken.IsCancellationRequested)
        {
            RecordFailure();
            throw;
        }
        finally
        {
            if (isProbe)
            {
                lock (_lock)
                {
                    _halfOpenProbeInFlight = false;
                }
            }
        }

        return result;
    }

    private void RecordSuccess()
    {
        if (_state == State.Closed && Volatile.Read(ref _consecutiveFailures) == 0)
        {
            return;
        }

        lock (_lock)
        {
            if (_state == State.HalfOpen)
            {
                _state = State.Closed;
                _consecutiveFailures = 0;
                _firstFailureTimestamp = 0;
                _halfOpenProbeInFlight = false;
                MessagingLog.CircuitBreakerClosed(_logger);
            }
            else if (_state == State.Closed)
            {
                _consecutiveFailures = 0;
                _firstFailureTimestamp = 0;
            }
        }
    }

    private void RecordFailure()
    {
        lock (_lock)
        {
            var now = _timeProvider.GetTimestamp();

            if (_firstFailureTimestamp != 0)
            {
                var windowElapsed = _timeProvider.GetElapsedTime(_firstFailureTimestamp);
                if (windowElapsed >= _options.SamplingDuration)
                {
                    _consecutiveFailures = 0;
                    _firstFailureTimestamp = 0;
                }
            }

            if (_consecutiveFailures == 0)
            {
                _firstFailureTimestamp = now;
            }

            _consecutiveFailures++;
            if (_state == State.HalfOpen || _consecutiveFailures >= _options.FailureThreshold)
            {
                _state = State.Open;
                _openedTimestamp = now;
                _halfOpenProbeInFlight = false;
                MessagingLog.CircuitBreakerOpened(_logger, _consecutiveFailures, _options.SamplingDuration);
            }
        }
    }
}
