// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Contracts;

using EricksonLopez.Result;

/// <summary>
/// Defines a strongly-typed consumer handler for processing distributed messages.
/// </summary>
/// <typeparam name="TMessage">The type of message payload to handle.</typeparam>
public interface IMessageHandler<in TMessage> where TMessage : notnull
{
    /// <summary>
    /// Handles the specified message asynchronously and returns a functional <see cref="Result"/>.
    /// </summary>
    /// <param name="message">The incoming strongly-typed message instance to handle.</param>
    /// <param name="context">The ambient execution context containing metadata, scope, and items.</param>
    /// <param name="cancellationToken">A token to monitor for cancellation requests during the asynchronous operation.</param>
    /// <returns>
    /// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation.
    /// The result contains a <see cref="Result"/> representing the processing outcome.
    /// </returns>
    ValueTask<Result> HandleAsync(
        TMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default);
}




