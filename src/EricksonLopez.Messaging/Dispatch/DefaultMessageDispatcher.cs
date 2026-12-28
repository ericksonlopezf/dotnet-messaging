// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.ObjectPool;

namespace EricksonLopez.Messaging.Dispatch;

using EricksonLopez.Result;

/// <summary>
/// Dispatches incoming raw serialized payloads and metadata to registered strongly-typed handlers through precompiled invokers and middleware.
/// </summary>
public sealed class DefaultMessageDispatcher : IMessageDispatcher, IHandlerRegistry, IKnownMessageTypeRegistry
{
    private const int MaxUpcastHops = 10;
    internal static readonly AsyncLocal<Type?> CurrentActiveHandlerType = new();

    private readonly IMessageSerializer _serializer;
    private readonly MiddlewarePipeline _pipeline;
    private readonly ObjectPool<MessageContext>? _contextPool;
    private readonly ConcurrentDictionary<string, ImmutableArray<HandlerBinding>> _bindings;
    private readonly ConcurrentDictionary<string, UpcastRoute> _upcastRoutes;
    private readonly ConcurrentDictionary<Type, string> _upcastSourceTypes;
    private readonly Lock _registrationLock = new();

    private sealed record UpcastRoute(Type SourceType, string TargetTypeName);

    /// <summary>
    /// Represents a compiled binding between a message type, its handler type, and an asynchronous invocation delegate.
    /// </summary>
    /// <param name="MessageType">The CLR type of the message.</param>
    /// <param name="HandlerType">The CLR type of the handler.</param>
    /// <param name="Invoker">The asynchronous invocation delegate.</param>
    public sealed record HandlerBinding(
        Type MessageType,
        Type HandlerType,
        Func<IServiceProvider, object, MessageContext, CancellationToken, ValueTask<Result>> Invoker)
    {
        internal MessageExecutionDelegate? ExecutionChain { get; init; }
        internal Func<IMessageSerializer, ReadOnlyMemory<byte>, TransportMessageMetadata, IServiceProvider, CancellationToken, MessageContext>? TypedContextCreator { get; init; }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="DefaultMessageDispatcher"/> class with the specified serializer, middlewares, registrations, and optional context pool.
    /// </summary>
    /// <param name="serializer">The message serializer used for payload deserialization.</param>
    /// <param name="middlewares">The collection of middleware components to execute during dispatch, if any.</param>
    /// <param name="bindings">The dictionary of preconfigured handler bindings, if any.</param>
    /// <param name="registrations">The collection of discovered handler registrations to configure, if any.</param>
    /// <param name="upcasters">The collection of registered message upcasters for schema version migration, if any.</param>
    /// <param name="contextPool">The optional object pool for recycling <see cref="MessageContext"/> instances, if any.</param>
    /// <exception cref="ArgumentNullException"><paramref name="serializer"/> is <see langword="null"/>.</exception>
    public DefaultMessageDispatcher(
        IMessageSerializer serializer,
        IEnumerable<IMessageMiddleware>? middlewares = null,
        IDictionary<string, IReadOnlyList<HandlerBinding>>? bindings = null,
        IEnumerable<IHandlerRegistration>? registrations = null,
        IEnumerable<IMessageUpcasterInvoker>? upcasters = null,
        ObjectPool<MessageContext>? contextPool = null)
    {
        _serializer = serializer ?? throw new ArgumentNullException(nameof(serializer));
        _pipeline = new MiddlewarePipeline(middlewares);
        _bindings = new ConcurrentDictionary<string, ImmutableArray<HandlerBinding>>(StringComparer.Ordinal);
        _contextPool = contextPool;

        if (bindings != null)
        {
            foreach (var kvp in bindings)
            {
                var builder = ImmutableArray.CreateBuilder<HandlerBinding>(kvp.Value.Count);
                foreach (var b in kvp.Value)
                {
                    var copy = b;
                    if (copy.ExecutionChain == null)
                    {
                        var invoker = copy.Invoker;
                        var expectedType = copy.MessageType;
                        copy = copy with
                        {
                            ExecutionChain = _pipeline.BuildChain((ctx, ct) =>
                            {
                                if (ctx.Message is not null && !expectedType.IsInstanceOfType(ctx.Message))
                                {
                                    return ValueTask.FromResult(Result.Failure(Error.Validation(
                                        code: "Messaging.UpcastingNotConfigured",
                                        description: $"Message '{ctx.Metadata.MessageType}' deserialized as '{ctx.Message.GetType().Name}' instead of expected '{expectedType.Name}'. Call options.AddUpcasting() in AddMessaging() when using message upcasters.")));
                                }

                                return invoker(ctx.ServiceProvider, ctx.Message!, ctx, ct);
                            })
                        };
                    }

                    builder.Add(copy);
                }

                _bindings[kvp.Key] = builder.ToImmutable();
            }
        }

        _upcastRoutes = new ConcurrentDictionary<string, UpcastRoute>(StringComparer.Ordinal);
        _upcastSourceTypes = new ConcurrentDictionary<Type, string>();

        if (registrations != null)
        {
            foreach (var registration in registrations)
            {
                registration.Register(this);
            }
        }

        if (upcasters != null)
        {
            foreach (var upcaster in upcasters)
            {
                RegisterUpcaster(upcaster);
            }
        }
    }

    /// <inheritdoc />
    public bool IsKnownMessageType(string? messageType)
    {
        return !string.IsNullOrWhiteSpace(messageType) &&
               (_bindings.ContainsKey(messageType) || _upcastRoutes.ContainsKey(messageType));
    }

    private void RegisterUpcaster(IMessageUpcasterInvoker upcaster)
    {
        var sourceTypeName = ResolveTypeName(upcaster.SourceType);
        var targetTypeName = ResolveTypeName(upcaster.TargetType);

        var route = new UpcastRoute(upcaster.SourceType, targetTypeName);
        _upcastRoutes[sourceTypeName] = route;
        _upcastRoutes[upcaster.SourceType.Name] = route;
        if (upcaster.SourceType.FullName is not null)
        {
            _upcastRoutes[upcaster.SourceType.FullName] = route;
        }

        _upcastSourceTypes[upcaster.SourceType] = targetTypeName;
    }

    private static string ResolveTypeName(Type type)
    {
        var attr = type.GetCustomAttribute<MessageTypeAttribute>();
        return attr?.TypeName ?? type.Name;
    }

    /// <summary>
    /// Registers a handler binding for the specified message type identifier.
    /// </summary>
    /// <typeparam name="TMessage">The type of the message payload to handle.</typeparam>
    /// <typeparam name="THandler">The type of the message handler.</typeparam>
    /// <param name="typeName">The unique message type identifier to associate with the handler.</param>
    /// <exception cref="ArgumentException"><paramref name="typeName"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    public void RegisterHandler<
        TMessage,
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] THandler>(string typeName)
        where TMessage : notnull
        where THandler : notnull, IMessageHandler<TMessage>
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(typeName);

        Func<IServiceProvider, object, MessageContext, CancellationToken, ValueTask<Result>> invoker = static async (sp, msg, ctx, ct) =>
        {
            try
            {
                var handler = sp.GetRequiredService<THandler>();
                TMessage message;
                if (ctx is MessageContext<TMessage> { HasOverriddenMessage: false } typed)
                {
                    message = typed.Value;
                }
                else if (msg is TMessage typedMsg)
                {
                    message = typedMsg;
                }
                else
                {
                    var actualTypeName = msg?.GetType().Name ?? "null";
                    return Result.Failure(Error.Validation(
                        code: "Messaging.UpcastingNotConfigured",
                        description: $"Message '{ctx.Metadata.MessageType}' resolved payload of type '{actualTypeName}', which is not assignable to '{typeof(TMessage).Name}'. Ensure options.AddUpcasting() is configured when registering message upcasters."));
                }

                return await handler.HandleAsync(message, ctx, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                return Result.Failure(Error.Unexpected(
                    code: "Messaging.HandlerUnhandledException",
                    description: $"Unhandled exception in handler {typeof(THandler).Name}: {SecretRedactor.Sanitize(ex.Message)}"));
            }
        };

        var chain = _pipeline.BuildChain((ctx, ct) =>
        {
            object msg = ctx is MessageContext<TMessage> { HasOverriddenMessage: false } ? null! : ctx.Message!;
            return invoker(ctx.ServiceProvider, msg, ctx, ct);
        });

        Func<IMessageSerializer, ReadOnlyMemory<byte>, TransportMessageMetadata, IServiceProvider, CancellationToken, MessageContext> typedContextCreator =
            static (serializer, payload, metadata, sp, ct) =>
            {
                var typedCtx = new MessageContext<TMessage>();
                typedCtx.Initialize(metadata, sp, ct);
                typedCtx.Value = serializer.Deserialize<TMessage>(payload);
                return typedCtx;
            };

        var binding = new HandlerBinding(
            MessageType: typeof(TMessage),
            HandlerType: typeof(THandler),
            Invoker: invoker)
        {
            ExecutionChain = chain,
            TypedContextCreator = typedContextCreator
        };

        lock (_registrationLock)
        {
            _bindings.AddOrUpdate(
                typeName,
                _ => ImmutableArray.Create(binding),
                (_, existing) =>
                {
                    foreach (var existingBinding in existing)
                    {
                        if (existingBinding.HandlerType == typeof(THandler))
                        {
                            return existing;
                        }
                    }

                    return existing.Add(binding);
                });
        }
    }

    private bool TryResolveTerminalBindingsFromChain(
        string initialTargetTypeName,
        Type initialSourceType,
        ImmutableArray<HandlerBinding>? initialBindings,
        out ImmutableArray<HandlerBinding> resolvedBindings,
        out bool cycleDetected)
    {
        resolvedBindings = initialBindings ?? default;
        cycleDetected = false;

        if (_upcastRoutes.IsEmpty && _upcastSourceTypes.IsEmpty)
        {
            return initialBindings.HasValue;
        }

        var visitedTypeNames = new HashSet<string>(StringComparer.Ordinal);
        var visitedClrTypes = new HashSet<Type> { initialSourceType };
        var currentTargetName = initialTargetTypeName;
        int hops = 0;

        while (!string.IsNullOrEmpty(currentTargetName))
        {
            if (hops >= MaxUpcastHops || !visitedTypeNames.Add(currentTargetName))
            {
                cycleDetected = true;
                return false;
            }

            hops++;

            if (_bindings.TryGetValue(currentTargetName, out var candidateBindings))
            {
                var candidateType = candidateBindings[0].MessageType;
                if (!visitedClrTypes.Add(candidateType))
                {
                    cycleDetected = true;
                    return false;
                }

                resolvedBindings = candidateBindings;
                if (_upcastSourceTypes.TryGetValue(candidateType, out var furtherTypeName))
                {
                    currentTargetName = furtherTypeName;
                    continue;
                }

                break;
            }

            if (_upcastRoutes.TryGetValue(currentTargetName, out var nextRoute))
            {
                if (nextRoute.SourceType != initialSourceType && !visitedClrTypes.Add(nextRoute.SourceType))
                {
                    cycleDetected = true;
                    return false;
                }

                currentTargetName = nextRoute.TargetTypeName;
                continue;
            }

            break;
        }

        return !resolvedBindings.IsDefaultOrEmpty;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentException"><paramref name="messageType"/> is <see langword="null"/>, empty, or consists only of white-space characters.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="metadata"/> or <paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public async ValueTask<Result> DispatchAsync(
        string messageType,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        IServiceProvider serviceProvider,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageType);
        ArgumentNullException.ThrowIfNull(metadata);
        ArgumentNullException.ThrowIfNull(serviceProvider);
        cancellationToken.ThrowIfCancellationRequested();

        ImmutableArray<HandlerBinding> effectiveBindings;
        Type deserializationType;

        if (_bindings.TryGetValue(messageType, out var directBindings))
        {
            deserializationType = directBindings[0].MessageType;
            if (_upcastSourceTypes.TryGetValue(deserializationType, out var nextTypeName))
            {
                if (!TryResolveTerminalBindingsFromChain(
                        initialTargetTypeName: nextTypeName,
                        initialSourceType: deserializationType,
                        initialBindings: directBindings,
                        out effectiveBindings,
                        out var cycleDetected))
                {
                    if (cycleDetected)
                    {
                        return Result.Failure(Error.Validation(
                            code: "Messaging.UpcastCycleDetected",
                            description: $"Cyclic or excessive upcast chain detected while resolving message type '{messageType}'."));
                    }
                }
            }
            else
            {
                effectiveBindings = directBindings;
            }
        }
        else if (_upcastRoutes.TryGetValue(messageType, out var upcastRoute))
        {
            deserializationType = upcastRoute.SourceType;
            if (!TryResolveTerminalBindingsFromChain(
                    initialTargetTypeName: upcastRoute.TargetTypeName,
                    initialSourceType: deserializationType,
                    initialBindings: null,
                    out effectiveBindings,
                    out var cycleDetected))
            {
                if (cycleDetected)
                {
                    return Result.Failure(Error.Validation(
                        code: "Messaging.UpcastCycleDetected",
                        description: $"Cyclic or excessive upcast chain detected while resolving message type '{messageType}'."));
                }

                return Result.Failure(Error.NotFound(
                    code: "Messaging.HandlerNotFound",
                    description: $"No registered message handler found for message type identifier '{messageType}'."));
            }
        }
        else
        {
            return Result.Failure(Error.NotFound(
                code: "Messaging.HandlerNotFound",
                description: $"No registered message handler found for message type identifier '{messageType}'."));
        }

        MessageContext context;
        bool isPooled = false;

        var typedCreator = effectiveBindings[0].TypedContextCreator;
        if (deserializationType.IsValueType &&
            typedCreator is not null &&
            deserializationType == effectiveBindings[0].MessageType)
        {
            try
            {
                context = typedCreator(_serializer, payload, metadata, serviceProvider, cancellationToken);
            }
            catch (Exception ex)
            {
                return Result.Failure(Error.Validation(
                    code: "Messaging.DeserializationFailed",
                    description: $"Failed to deserialize payload for type '{messageType}': {SecretRedactor.Sanitize(ex.Message)}"));
            }
        }
        else
        {
            object deserializedMessage;
            try
            {
                deserializedMessage = _serializer.Deserialize(payload, deserializationType);
            }
            catch (Exception ex)
            {
                return Result.Failure(Error.Validation(
                    code: "Messaging.DeserializationFailed",
                    description: $"Failed to deserialize payload for type '{messageType}': {SecretRedactor.Sanitize(ex.Message)}"));
            }

            if (_contextPool is not null)
            {
                context = _contextPool.Get();
                context.Initialize(metadata, serviceProvider, cancellationToken, deserializedMessage);
                isPooled = true;
            }
            else
            {
                context = new MessageContext(metadata, serviceProvider, cancellationToken)
                {
                    Message = deserializedMessage
                };
            }
        }

        try
        {
            if (effectiveBindings.Length == 1)
            {
                var binding = effectiveBindings[0];
                return await binding.ExecutionChain!(context, cancellationToken).ConfigureAwait(false);
            }

            var initialMessageSnapshot = context.Message;
            var scopeFactory = serviceProvider.GetService<IServiceScopeFactory>();
            var errors = new List<Error>();

            foreach (var binding in effectiveBindings)
            {
                cancellationToken.ThrowIfCancellationRequested();

                IServiceScope? handlerScope = scopeFactory?.CreateScope();
                var previousHandler = CurrentActiveHandlerType.Value;
                try
                {
                    CurrentActiveHandlerType.Value = binding.HandlerType;
                    context.ServiceProvider = handlerScope?.ServiceProvider ?? serviceProvider;
                    if (initialMessageSnapshot is not null)
                    {
                        context.Message = initialMessageSnapshot;
                    }

                    var result = await binding.ExecutionChain!(context, cancellationToken).ConfigureAwait(false);
                    if (result.IsFailure)
                    {
                        errors.Add(result.Error);
                    }
                }
                finally
                {
                    CurrentActiveHandlerType.Value = previousHandler;
                    context.ServiceProvider = serviceProvider;
                    handlerScope?.Dispose();
                }
            }

            if (errors.Count > 0)
            {
                return Result.Failure(Error.Failure(
                    "Messaging.DispatchFailed",
                    $"Dispatch completed with {errors.Count} handler errors."));
            }

            return Result.Success();
        }
        finally
        {
            if (isPooled)
            {
                _contextPool!.Return(context);
            }
        }
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="items"/> or <paramref name="serviceProvider"/> is <see langword="null"/>.</exception>
    public async ValueTask<Result> DispatchBatchAsync(
        IEnumerable<MessageDispatchItem> items,
        IServiceProvider serviceProvider,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(items);
        ArgumentNullException.ThrowIfNull(serviceProvider);

        var errors = new List<Error>();

        foreach (var item in items)
        {
            var result = await DispatchAsync(item.MessageType, item.Payload, item.Metadata, serviceProvider, cancellationToken).ConfigureAwait(false);
            if (result.IsFailure)
            {
                errors.Add(result.Error);
            }
        }

        if (errors.Count > 0)
        {
            return Result.Failure(Error.Failure("Messaging.BatchPartialFailure", $"Batch completed with {errors.Count} errors."));
        }

        return Result.Success();
    }
}
