// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Middleware;

/// <summary>
/// Intercepts incoming messages to detect and suppress duplicate executions based on message identity, tenant context, and handler scope.
/// </summary>
public sealed class MessageDeduplicationMiddleware : IMessageMiddleware
{
    private readonly IMessageDeduplicationStore _store;
    private readonly MessageDeduplicationOptions _options;
    private readonly ILogger<MessageDeduplicationMiddleware> _logger;

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageDeduplicationMiddleware"/> class.
    /// </summary>
    /// <param name="store">The deduplication state store.</param>
    /// <param name="options">The deduplication options.</param>
    /// <param name="logger">The diagnostic logger.</param>
    /// <exception cref="ArgumentNullException"><paramref name="store"/> is <see langword="null"/>.</exception>
    public MessageDeduplicationMiddleware(
        IMessageDeduplicationStore store,
        IOptions<MessageDeduplicationOptions>? options = null,
        ILogger<MessageDeduplicationMiddleware>? logger = null)
    {
        _store = store ?? throw new ArgumentNullException(nameof(store));
        _options = options?.Value ?? new MessageDeduplicationOptions();
        _logger = logger ?? NullLogger<MessageDeduplicationMiddleware>.Instance;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="context"/> or <paramref name="next"/> is <see langword="null"/>.</exception>
    public async ValueTask<EricksonLopez.Result.Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        cancellationToken.ThrowIfCancellationRequested();

        if (!_options.Enabled)
        {
            return await next(context, cancellationToken).ConfigureAwait(false);
        }

        var messageId = context.Metadata.MessageId;
        if (string.IsNullOrWhiteSpace(messageId))
        {
            return await next(context, cancellationToken).ConfigureAwait(false);
        }

        if (_store is IMessageIdempotencyLifecycleStore lifecycleStore)
        {
            return await InvokeWithLifecycleStoreAsync(lifecycleStore, messageId, context, next, cancellationToken).ConfigureAwait(false);
        }

        var isNew = await _store.TryAcquireAsync(messageId, _options.Expiration, cancellationToken).ConfigureAwait(false);
        if (!isNew)
        {
            MessagingDiagnostics.MessagesDeduplicated.Add(1, MessagingDiagnostics.CreateMessageTypeTags(context.Metadata.MessageType));
            MessagingLog.DuplicateMessageSuppressed(_logger, messageId, context.Metadata.MessageType);

            return EricksonLopez.Result.Result.Success();
        }

        EricksonLopez.Result.Result result;
        try
        {
            result = await next(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception)
        {
            await _store.ReleaseAsync(messageId, CancellationToken.None).ConfigureAwait(false);
            throw;
        }

        if (result.IsFailure)
        {
            await _store.ReleaseAsync(messageId, CancellationToken.None).ConfigureAwait(false);
        }

        return result;
    }

    private async ValueTask<EricksonLopez.Result.Result> InvokeWithLifecycleStoreAsync(
        IMessageIdempotencyLifecycleStore lifecycleStore,
        string messageId,
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        var tenantId = context.Metadata.TenantId;
        var handlerScope = DefaultMessageDispatcher.CurrentActiveHandlerType.Value?.FullName ?? context.Metadata.MessageType;

        var claim = await lifecycleStore.TryAcquireClaimAsync(
            messageId: messageId,
            tenantId: tenantId,
            handlerScope: handlerScope,
            leaseDuration: _options.Expiration,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        if (claim.Outcome != DeduplicationClaimOutcome.Acquired)
        {
            MessagingDiagnostics.MessagesDeduplicated.Add(1, MessagingDiagnostics.CreateMessageTypeTags(context.Metadata.MessageType));

            if (claim.Outcome == DeduplicationClaimOutcome.InFlightConflict && _options.RejectInFlightDuplicates)
            {
                MessagingLog.InFlightDuplicateDeferred(_logger, messageId, context.Metadata.MessageType);

                return EricksonLopez.Result.Result.Failure(Error.Conflict(
                    code: "Messaging.Deduplication.InFlightConflict",
                    description: $"Message '{messageId}' is currently being processed by another active consumer."));
            }

            MessagingLog.DuplicateMessageSuppressed(_logger, messageId, context.Metadata.MessageType);

            return EricksonLopez.Result.Result.Success();
        }

        EricksonLopez.Result.Result result;
        try
        {
            result = await next(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception)
        {
            await lifecycleStore.ReleaseClaimAsync(messageId, tenantId, handlerScope, claim, CancellationToken.None).ConfigureAwait(false);
            throw;
        }

        if (result.IsFailure)
        {
            await lifecycleStore.ReleaseClaimAsync(messageId, tenantId, handlerScope, claim, CancellationToken.None).ConfigureAwait(false);
        }
        else
        {
            await lifecycleStore.CompleteClaimAsync(messageId, tenantId, handlerScope, claim, CancellationToken.None).ConfigureAwait(false);
        }

        return result;
    }
}
