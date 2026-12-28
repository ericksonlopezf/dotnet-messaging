// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Strongly-typed execution context containing an inline typed message payload to avoid boxing value types.
/// </summary>
/// <typeparam name="TMessage">The initial deserialized type of the message payload.</typeparam>
internal sealed class MessageContext<TMessage> : MessageContext where TMessage : notnull
{
    private bool _hasOverriddenMessage;
    private object? _overriddenMessage;

    /// <summary>
    /// Strongly-typed inline field for message payload, eliminating heap boxing for value types on the un-upcasted hot path.
    /// </summary>
    public TMessage Value = default!;

    /// <summary>
    /// Gets a value indicating whether middleware replaced the strongly-typed payload with an upgraded <see cref="IMessage"/> contract instance (e.g., during schema upcasting).
    /// </summary>
    internal bool HasOverriddenMessage => _hasOverriddenMessage;

    /// <inheritdoc />
    public override object? Message
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return _hasOverriddenMessage ? _overriddenMessage : Value;
        }
        set
        {
            ThrowIfDisposedOrReturned();
            ArgumentNullException.ThrowIfNull(value);

            if (value is TMessage typedValue)
            {
                Value = typedValue;
                _hasOverriddenMessage = false;
                _overriddenMessage = null;
            }
            else if (value is IMessage)
            {
                _hasOverriddenMessage = true;
                _overriddenMessage = value;
                Value = default!;
            }
            else
            {
                Value = (TMessage)value;
            }
        }
    }

    internal MessageContext()
    {
    }

    internal override void Reset()
    {
        base.Reset();
        Value = default!;
        _hasOverriddenMessage = false;
        _overriddenMessage = null;
    }
}
