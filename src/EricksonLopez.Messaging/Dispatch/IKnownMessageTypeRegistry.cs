// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Dispatch;

/// <summary>
/// Defines a lookup capability for verifying whether a wire message type identifier corresponds to a registered handler or upcast route.
/// </summary>
public interface IKnownMessageTypeRegistry
{
    /// <summary>
    /// Determines whether the specified message type identifier is registered in the dispatcher or upcasting table.
    /// </summary>
    /// <param name="messageType">The wire message type identifier to inspect.</param>
    /// <returns><see langword="true"/> if the message type is known; otherwise, <see langword="false"/>.</returns>
    bool IsKnownMessageType(string? messageType);
}
