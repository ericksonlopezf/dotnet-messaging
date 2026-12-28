// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
namespace EricksonLopez.Messaging.Middleware;

using EricksonLopez.Result;

/// <summary>
/// Provides safety middleware that catches unhandled exceptions during handler execution and converts them into functional <see cref="Result"/> failures.
/// </summary>
public sealed class ExceptionHandlingMiddleware : IMessageMiddleware
{
    /// <inheritdoc />
    public async ValueTask<Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        try
        {
            return await next(context, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            return Result.Failure(Error.Failure(
                code: "Messaging.Cancelled",
                description: "Message processing was cancelled by caller or host shutdown."));
        }
        catch (Exception ex)
        {
            return Result.Failure(Error.Unexpected(
                code: "Messaging.UnhandledException",
                description: $"Unhandled exception of type '{ex.GetType().Name}': {SecretRedactor.Sanitize(ex.Message)}"));
        }
    }
}
