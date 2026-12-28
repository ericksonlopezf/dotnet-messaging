// Copyright © Erickson Lopez. MIT License.
using System;
using System.Diagnostics.CodeAnalysis;
using System.Linq;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.ObjectPool;

namespace EricksonLopez.Messaging.Extensions;

/// <summary>
/// Provides a fluent configuration builder for messaging middleware and options.
/// </summary>
public sealed class MessagingOptionsBuilder
{
    /// <summary>
    /// Gets the service collection being configured.
    /// </summary>
    public IServiceCollection Services { get; }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingOptionsBuilder"/> class with the specified service collection.
    /// </summary>
    /// <param name="services">The service collection instance to configure.</param>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public MessagingOptionsBuilder(IServiceCollection services)
    {
        Services = services ?? throw new ArgumentNullException(nameof(services));
    }

    /// <summary>
    /// Registers a custom middleware into the message processing pipeline.
    /// </summary>
    /// <typeparam name="TMiddleware">The type of middleware implementation to register.</typeparam>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddMiddleware<
        [DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TMiddleware>()
        where TMiddleware : class, IMessageMiddleware
    {
        Services.AddSingleton<IMessageMiddleware, TMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds retry middleware with exponential backoff and full-jitter randomization to the message processing pipeline.
    /// Calling this method multiple times replaces the previous <see cref="RetryMiddleware"/> registration so retries do not multiply accidentally across modules.
    /// </summary>
    /// <param name="configure">The delegate to configure retry options including maximum attempts, initial delay, and time provider, if specified.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddRetry(Action<RetryOptions>? configure = null)
    {
        var options = new RetryOptions();
        configure?.Invoke(options);
        var instance = new RetryMiddleware(options);

        for (int i = Services.Count - 1; i >= 0; i--)
        {
            var descriptor = Services[i];
            if (descriptor.ServiceType == typeof(IMessageMiddleware) &&
                (descriptor.ImplementationType == typeof(RetryMiddleware) || descriptor.ImplementationInstance is RetryMiddleware))
            {
                Services.RemoveAt(i);
            }
        }

        Services.AddSingleton<IMessageMiddleware>(instance);
        return this;
    }

    /// <summary>
    /// Adds exception handling middleware that catches unhandled exceptions and converts them into
    /// <see cref="EricksonLopez.Result.Result"/> failures, preventing raw exceptions from escaping the pipeline.
    /// </summary>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddExceptionHandling()
    {
        AddIdempotentMiddleware<ExceptionHandlingMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds structured logging middleware that records message processing events with full context correlation.
    /// </summary>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddLogging()
    {
        AddIdempotentMiddleware<LoggingMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds distributed tracing middleware that propagates and creates W3C <c>traceparent</c> spans
    /// across messaging operations.
    /// </summary>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddTracing()
    {
        AddIdempotentMiddleware<TracingMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds circuit breaker resilience middleware to the message processing pipeline.
    /// Repeated calls do not duplicate the middleware registration.
    /// </summary>
    /// <param name="configure">The delegate to configure circuit breaker options, if specified.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddCircuitBreaker(Action<CircuitBreakerOptions>? configure = null)
    {
        if (configure is not null)
        {
            Services.Configure(configure);
        }

        AddIdempotentMiddleware<CircuitBreakerMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds handler execution timeout middleware to the message processing pipeline using an explicit timeout duration.
    /// Repeated calls do not duplicate the middleware registration.
    /// </summary>
    /// <param name="timeout">The maximum allowed execution duration per message. Must be a positive, finite duration.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddHandlerTimeout(TimeSpan timeout)
    {
        Services.Configure<HandlerTimeoutOptions>(opts => opts.Timeout = timeout);
        AddIdempotentMiddleware<HandlerTimeoutMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds handler execution timeout middleware to the message processing pipeline using a configuration delegate.
    /// Repeated calls do not duplicate the middleware registration.
    /// </summary>
    /// <param name="configure">The delegate to configure <see cref="HandlerTimeoutOptions"/> with custom timeout and time provider settings, if specified.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddHandlerTimeout(Action<HandlerTimeoutOptions>? configure = null)
    {
        if (configure is not null)
        {
            Services.Configure(configure);
        }

        AddIdempotentMiddleware<HandlerTimeoutMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds message schema upcasting middleware to automatically upgrade legacy message schemas.
    /// Repeated calls do not duplicate the middleware registration.
    /// </summary>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddUpcasting()
    {
        AddIdempotentMiddleware<MessageUpcastingMiddleware>();
        return this;
    }

    /// <summary>
    /// Adds message deduplication middleware to prevent repeated execution of duplicate messages based on message identity.
    /// Repeated calls do not duplicate the middleware registration.
    /// </summary>
    /// <param name="configure">The delegate to configure deduplication options including retention duration, if specified.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    public MessagingOptionsBuilder AddDeduplication(Action<MessageDeduplicationOptions>? configure = null)
    {
        if (configure is not null)
        {
            Services.Configure(configure);
        }

        Services.TryAddSingleton<IMessageDeduplicationStore, InMemoryMessageDeduplicationStore>();
        AddIdempotentMiddleware<MessageDeduplicationMiddleware>();
        return this;
    }

    /// <summary>
    /// Configures message consumer execution options such as unhandled failure acknowledgement behavior.
    /// </summary>
    /// <param name="configure">The delegate to configure <see cref="MessageConsumerOptions"/>.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    public MessagingOptionsBuilder ConfigureConsumer(Action<MessageConsumerOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        Services.Configure(configure);
        return this;
    }

    /// <summary>
    /// Enables high-performance object pooling for <see cref="MessageContext"/> instances to eliminate allocations during message dispatch.
    /// </summary>
    /// <param name="maximumRetained">The maximum number of pooled message context instances to retain in memory. Defaults to 1024.</param>
    /// <returns>The current <see cref="MessagingOptionsBuilder"/> instance.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maximumRetained"/> is less than or equal to zero.</exception>
    public MessagingOptionsBuilder EnableMessageContextPooling(int maximumRetained = 1024)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maximumRetained);
        Services.TryAddSingleton<ObjectPool<MessageContext>>(_ =>
            new DefaultObjectPool<MessageContext>(new MessageContextPooledObjectPolicy(), maximumRetained));
        return this;
    }

    private void AddIdempotentMiddleware<[DynamicallyAccessedMembers(DynamicallyAccessedMemberTypes.PublicConstructors)] TMiddleware>()
        where TMiddleware : class, IMessageMiddleware
    {
        if (!Services.Any(d => d.ServiceType == typeof(IMessageMiddleware) && d.ImplementationType == typeof(TMiddleware)))
        {
            Services.AddSingleton<IMessageMiddleware, TMiddleware>();
        }
    }
}
