// Copyright © Erickson Lopez. MIT License.
using System.Diagnostics.CodeAnalysis;
using System.Threading;
using System.Threading.Tasks;

namespace EricksonLopez.Messaging.Middleware;

using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;

/// <summary>
/// Encapsulates an asynchronous continuation step in the message processing middleware pipeline.
/// </summary>
/// <param name="context">The ambient message execution context.</param>
/// <param name="cancellationToken">A token that can be used to cancel the asynchronous operation.</param>
/// <returns>
/// A <see cref="ValueTask{TResult}"/> representing the asynchronous (or synchronously completed) operation. The result contains a <see cref="Result"/>
/// indicating the execution outcome.
/// </returns>
[SuppressMessage("Naming", "CA1711:Identifiers should not have incorrect suffix", Justification = "MessageExecutionDelegate is an intentional public pipeline delegate contract name.")]
public delegate ValueTask<Result> MessageExecutionDelegate(
    MessageContext context,
    CancellationToken cancellationToken);
