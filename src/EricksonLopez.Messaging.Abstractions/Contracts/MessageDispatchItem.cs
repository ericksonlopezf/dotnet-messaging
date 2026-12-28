// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Represents an item in a batch message dispatch operation.
/// </summary>
/// <remarks>
/// A <see langword="default"/>(<see cref="MessageDispatchItem"/>) instance has uninitialized <see langword="null"/>
/// <see cref="MessageType"/> and <see cref="Metadata"/> fields and an empty <see cref="Payload"/>; always construct
/// instances with explicit values.
/// </remarks>
/// <param name="MessageType">The message type identifier.</param>
/// <param name="Payload">The raw message payload bytes.</param>
/// <param name="Metadata">The accompanying message metadata.</param>
public readonly record struct MessageDispatchItem(
    string MessageType,
    ReadOnlyMemory<byte> Payload,
    TransportMessageMetadata Metadata);
