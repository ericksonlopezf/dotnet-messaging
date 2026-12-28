// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;

namespace EricksonLopez.Messaging.Serialization;

/// <summary>
/// Provides JSON serialization and deserialization supporting Native AOT through <see cref="IJsonTypeInfoResolver"/> and <see cref="JsonSerializerOptions"/>.
/// </summary>
public sealed class NativeAotJsonSerializer : IMessageSerializer
{
    private const int DefaultMaxDepth = 64;
    private readonly JsonSerializerOptions _options;

    /// <inheritdoc />
    public string ContentType => "application/json";

    /// <summary>
    /// Initializes a new instance of the <see cref="NativeAotJsonSerializer"/> class with default Native AOT source-generated metadata contexts.
    /// </summary>
    public NativeAotJsonSerializer()
        : this((IEnumerable<IJsonTypeInfoResolver>?)null, (IOptions<JsonSerializerOptions>?)null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NativeAotJsonSerializer"/> class with the specified type info resolver.
    /// </summary>
    /// <param name="resolver">The source-generated type info resolver.</param>
    public NativeAotJsonSerializer(IJsonTypeInfoResolver resolver)
        : this([resolver!], (IOptions<JsonSerializerOptions>?)null)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NativeAotJsonSerializer"/> class with the specified resolver and options.
    /// </summary>
    /// <param name="resolver">The source-generated type info resolver, if specified.</param>
    /// <param name="options">The JSON serializer options from dependency injection, if specified.</param>
    public NativeAotJsonSerializer(IJsonTypeInfoResolver? resolver, IOptions<JsonSerializerOptions>? options)
        : this([resolver!], options)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NativeAotJsonSerializer"/> class combining all registered <see cref="IJsonTypeInfoResolver"/> instances with optional <see cref="JsonSerializerOptions"/>.
    /// </summary>
    /// <param name="resolvers">The collection of source-generated type info resolvers registered in dependency injection.</param>
    /// <param name="options">The JSON serializer options from dependency injection, if specified.</param>
    [ActivatorUtilitiesConstructor]
    public NativeAotJsonSerializer(IEnumerable<IJsonTypeInfoResolver>? resolvers, IOptions<JsonSerializerOptions>? options)
    {
        _options = BuildResolvedOptions(resolvers, options?.Value, isExplicitOptionsInstance: false);
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="NativeAotJsonSerializer"/> class with the specified serializer options.
    /// </summary>
    /// <param name="options">The JSON serializer options configured with source-generated contexts, if specified.</param>
    public NativeAotJsonSerializer(JsonSerializerOptions? options)
    {
        _options = BuildResolvedOptions(null, options, isExplicitOptionsInstance: options is not null);
    }

    private static JsonSerializerOptions BuildResolvedOptions(
        IEnumerable<IJsonTypeInfoResolver>? resolvers,
        JsonSerializerOptions? configuredOptions,
        bool isExplicitOptionsInstance)
    {
        bool useFrameworkDefaults = configuredOptions is null ||
            (!isExplicitOptionsInstance &&
             configuredOptions.TypeInfoResolver is null &&
             configuredOptions.PropertyNamingPolicy is null &&
             configuredOptions.Converters.Count == 0 &&
             configuredOptions.MaxDepth == 0);

        var target = useFrameworkDefaults
            ? new JsonSerializerOptions
            {
                PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
                PropertyNameCaseInsensitive = true,
                DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
                MaxDepth = DefaultMaxDepth
            }
            : new JsonSerializerOptions(configuredOptions!);

        if (target.MaxDepth == 0)
        {
            target.MaxDepth = DefaultMaxDepth;
        }

        var combined = new List<IJsonTypeInfoResolver>();
        if (target.TypeInfoResolver is not null)
        {
            combined.Add(target.TypeInfoResolver);
        }

        if (resolvers is not null)
        {
            foreach (var r in resolvers)
            {
                if (r is not null && !combined.Contains(r))
                {
                    combined.Add(r);
                }
            }
        }

        bool preserveCallerDefaultResolver =
            !useFrameworkDefaults &&
            configuredOptions!.TypeInfoResolver is null &&
            combined.Count == 0 &&
            JsonSerializer.IsReflectionEnabledByDefault;

        if (!preserveCallerDefaultResolver)
        {
            if (!combined.Contains(MessagingJsonContext.Default))
            {
                combined.Add(MessagingJsonContext.Default);
            }

            target.TypeInfoResolver = JsonTypeInfoResolver.Combine(combined.ToArray());
        }

        return target;
    }

    private static ReadOnlySpan<byte> StripUtf8Bom(ReadOnlySpan<byte> span)
    {
        if (span.Length >= 3 && span[0] == 0xEF && span[1] == 0xBB && span[2] == 0xBF)
        {
            return span.Slice(3);
        }

        return span;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    public ReadOnlyMemory<byte> Serialize<T>(T message) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(message);
        return JsonSerializer.SerializeToUtf8Bytes<T>(message, _options);
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="writer"/> is <see langword="null"/>.</exception>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    public void Serialize<T>(T message, IBufferWriter<byte> writer) where T : notnull
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(writer);
        using var utf8Writer = new Utf8JsonWriter(writer);
        JsonSerializer.Serialize<T>(utf8Writer, message, _options);
    }

    /// <inheritdoc />
    /// <exception cref="InvalidOperationException"><paramref name="bytes"/> is empty, or deserialization produced a <see langword="null"/> value for <typeparamref name="T"/>.</exception>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    public T Deserialize<T>(ReadOnlyMemory<byte> bytes)
    {
        var span = StripUtf8Bom(bytes.Span);
        if (span.IsEmpty)
        {
            throw new InvalidOperationException("Cannot deserialize empty byte buffer.");
        }

        var result = JsonSerializer.Deserialize<T>(span, _options);
        if (result is null)
        {
            throw new InvalidOperationException($"Deserialization produced null value for type '{typeof(T).FullName}'.");
        }

        return result;
    }

    /// <inheritdoc />
    /// <exception cref="ArgumentNullException"><paramref name="messageType"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="bytes"/> is empty, or deserialization produced a <see langword="null"/> value for <paramref name="messageType"/>.</exception>
    [UnconditionalSuppressMessage("Trimming", "IL2026:RequiresUnreferencedCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    [UnconditionalSuppressMessage("AOT", "IL3050:RequiresDynamicCode", Justification = "All message types are resolved through source-generated IJsonTypeInfoResolver instances configured in _options.TypeInfoResolver when reflection is disabled.")]
    public object Deserialize(ReadOnlyMemory<byte> bytes, Type messageType)
    {
        ArgumentNullException.ThrowIfNull(messageType);
        var span = StripUtf8Bom(bytes.Span);
        if (span.IsEmpty)
        {
            throw new InvalidOperationException("Cannot deserialize empty byte buffer.");
        }

        var result = JsonSerializer.Deserialize(span, messageType, _options);
        if (result is null)
        {
            throw new InvalidOperationException($"Deserialization produced null value for type '{messageType.FullName}'.");
        }

        return result;
    }
}
