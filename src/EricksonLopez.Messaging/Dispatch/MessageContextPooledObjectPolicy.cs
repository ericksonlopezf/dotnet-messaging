// Copyright © Erickson Lopez. MIT License.
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.ObjectPool;

namespace EricksonLopez.Messaging.Dispatch;

/// <summary>
/// Provides a pooled object policy for recycling <see cref="MessageContext"/> instances.
/// </summary>
internal sealed class MessageContextPooledObjectPolicy : IPooledObjectPolicy<MessageContext>
{
    /// <inheritdoc />
    public MessageContext Create() => new MessageContext();

    /// <inheritdoc />
    public bool Return(MessageContext obj)
    {
        obj.Reset();
        return true;
    }
}
