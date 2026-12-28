// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;

namespace EricksonLopez.Messaging.Contracts;

/// <summary>
/// Encapsulates ambient execution context supplied to message handlers and middleware during message consumption.
/// </summary>
public class MessageContext
{
    private static readonly TransportMessageMetadata DisposedMetadataSentinel = new(
        MessageId: string.Empty,
        MessageType: string.Empty,
        Timestamp: default,
        CorrelationId: string.Empty);

    private TransportMessageMetadata _metadata;
    private IServiceProvider _serviceProvider;
    private CancellationToken _cancellationToken;
    private object? _message;
    private IDictionary<string, object?>? _items;

    /// <summary>
    /// Gets the metadata associated with the current message.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    public TransportMessageMetadata Metadata
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return _metadata;
        }
        internal set => _metadata = value;
    }

    /// <summary>
    /// Gets the scoped service provider configured for this execution scope.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    public IServiceProvider ServiceProvider
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return _serviceProvider;
        }
        internal set => _serviceProvider = value;
    }

    /// <summary>
    /// Gets or sets the cancellation token that signals the current message execution should be abandoned.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    public CancellationToken CancellationToken
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return _cancellationToken;
        }
        set
        {
            ThrowIfDisposedOrReturned();
            _cancellationToken = value;
        }
    }

    /// <summary>
    /// Gets or sets the deserialized message payload instance, which middleware components may replace during upcasting.
    /// </summary>
    /// <remarks>
    /// Middleware components such as the message upcasting middleware may assign
    /// an upgraded schema version to this property before the terminal handler is invoked.
    /// </remarks>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    public virtual object? Message
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return _message;
        }
        set
        {
            ThrowIfDisposedOrReturned();
            _message = value;
        }
    }

    /// <summary>
    /// Gets a thread-safe mutable dictionary for sharing arbitrary state between middleware components and the terminal handler within a single message execution.
    /// </summary>
    /// <remarks>Keys are compared using ordinal string comparison. Never returns <see langword="null"/>. Lazily and atomically initialized on first access.</remarks>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    public IDictionary<string, object?> Items
    {
        get
        {
            ThrowIfDisposedOrReturned();
            return LazyInitializer.EnsureInitialized(
                ref _items,
                static () => new ConcurrentDictionary<string, object?>(StringComparer.Ordinal));
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageContext"/> class with the specified metadata and service provider.
    /// </summary>
    /// <param name="metadata">The transport metadata associated with the incoming message.</param>
    /// <param name="serviceProvider">The scoped service provider for dependency resolution within the message execution scope.</param>
    /// <param name="cancellationToken">A token that can be used to cancel the message processing.</param>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> or <paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public MessageContext(
        TransportMessageMetadata metadata,
        IServiceProvider serviceProvider,
        CancellationToken cancellationToken = default)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _cancellationToken = cancellationToken;
    }

    internal MessageContext()
    {
        _metadata = DisposedMetadataSentinel;
        _serviceProvider = null!;
    }

    internal void Initialize(
        TransportMessageMetadata metadata,
        IServiceProvider serviceProvider,
        CancellationToken cancellationToken,
        object? message = null)
    {
        _metadata = metadata ?? throw new ArgumentNullException(nameof(metadata));
        _serviceProvider = serviceProvider ?? throw new ArgumentNullException(nameof(serviceProvider));
        _cancellationToken = cancellationToken;
        _message = message;
    }

    internal virtual void Reset()
    {
        _metadata = DisposedMetadataSentinel;
        _serviceProvider = null!;
        _cancellationToken = default;
        _message = null;
        _items?.Clear();
    }

    /// <summary>
    /// Throws an <see cref="ObjectDisposedException"/> if the context has completed execution and been returned to the object pool.
    /// </summary>
    /// <exception cref="ObjectDisposedException">The context has completed its execution scope and been returned to the object pool.</exception>
    protected void ThrowIfDisposedOrReturned()
    {
        if (ReferenceEquals(_metadata, DisposedMetadataSentinel))
        {
            throw new ObjectDisposedException(nameof(MessageContext), "MessageContext has completed its execution scope and been returned to the object pool.");
        }
    }
}
