// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Middleware;

using System.Diagnostics;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

/// <summary>
/// Provides structured logging middleware for the message processing pipeline.
/// </summary>
/// <remarks>
/// <para>
/// When an exception propagates from the next middleware or handler, <see cref="LoggingMiddleware"/> logs the error
/// at <c>Error</c> level and then re-throws the exception. It does not convert exceptions into
/// <see cref="EricksonLopez.Result.Result"/> failures.
/// </para>
/// <para>
/// If unhandled exceptions must be captured as functional results, ensure <see cref="ExceptionHandlingMiddleware"/>
/// is registered earlier in the pipeline (before <see cref="LoggingMiddleware"/>). Both middlewares are part of
/// the default pipeline registered by <c>AddMessaging()</c>.
/// </para>
/// </remarks>
public sealed class LoggingMiddleware : IMessageMiddleware
{
    private readonly ILogger<LoggingMiddleware> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="LoggingMiddleware"/> class with the specified logger.
    /// </summary>
    /// <param name="logger">The logger instance, if specified.</param>
    public LoggingMiddleware(ILogger<LoggingMiddleware>? logger = null)
    {
        _logger = logger ?? NullLogger<LoggingMiddleware>.Instance;
    }

    /// <inheritdoc />
    [System.Diagnostics.CodeAnalysis.SuppressMessage("Major Code Smell", "S2139:Exceptions should be either logged or rethrown but not both", Justification = "LoggingMiddleware is explicitly designed to log execution metrics and exceptions before rethrowing.")]
    public async ValueTask<Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        var metadata = context.Metadata;

        MessagingLog.ProcessingMessage(
            _logger,
            metadata.MessageType,
            metadata.MessageId,
            metadata.CorrelationId);

        var startTimestamp = Stopwatch.GetTimestamp();
        try
        {
            var result = await next(context, cancellationToken).ConfigureAwait(false);

            if (result.IsSuccess)
            {
                if (_logger.IsEnabled(LogLevel.Information))
                {
                    var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                    MessagingLog.ProcessedMessageSuccess(
                        _logger,
                        metadata.MessageType,
                        metadata.MessageId,
                        elapsedMs);
                }
            }
            else
            {
                if (_logger.IsEnabled(LogLevel.Warning))
                {
                    MessagingLog.ProcessedMessageFailure(
                        _logger,
                        metadata.MessageType,
                        metadata.MessageId,
                        result.Error.Code,
                        result.Error.Description);
                }
            }

            return result;
        }
        catch (Exception ex)
        {
            if (_logger.IsEnabled(LogLevel.Error))
            {
                var elapsedMs = Stopwatch.GetElapsedTime(startTimestamp).TotalMilliseconds;
                MessagingLog.ProcessedMessageException(
                    _logger,
                    ex,
                    metadata.MessageType,
                    metadata.MessageId,
                    elapsedMs);
            }
            throw;
        }
    }
}



