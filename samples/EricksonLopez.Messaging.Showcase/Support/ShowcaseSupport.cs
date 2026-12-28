// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Support;

using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

public static class ShowcasePrinter
{
    public static void Section(string title)
    {
        Console.ForegroundColor = ConsoleColor.Yellow;
        Console.WriteLine($"\n--- {title} ---");
        Console.ResetColor();
    }

    public static void PrintResult(string operation, Result result)
    {
        if (result.IsSuccess)
        {
            Console.ForegroundColor = ConsoleColor.Green;
            Console.WriteLine($"[{operation}] v Success");
            Console.ResetColor();
        }
        else
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine($"[{operation}] x Failure: [{result.Error.Code}] {result.Error.Description}");
            Console.ResetColor();
        }
    }

    public static IHost BuildMinimalHost(Action<IServiceCollection>? configureServices = null)
    {
        var builder = Host.CreateApplicationBuilder();
        builder.Services.AddMessaging();
        builder.Services.AddSingleton<IJsonTypeInfoResolver>(ShowcaseJsonContext.Default);
        configureServices?.Invoke(builder.Services);
        return builder.Build();
    }
}

public sealed class OrderPlacedUpcaster : IMessageUpcaster<OrderPlacedEventV1, OrderPlacedEventV2>
{
    public OrderPlacedEventV2 Upcast(OrderPlacedEventV1 oldMessage, TransportMessageMetadata metadata)
    {
        return new OrderPlacedEventV2(
            OrderId: oldMessage.OrderId,
            OrderNumber: oldMessage.OrderNumber,
            Amount: oldMessage.Amount,
            Currency: "USD",
            Channel: "Legacy-Web");
    }
}

public sealed class CustomOrderPartitionKeyResolver : IPartitionKeyResolver
{
    public string? Resolve<TMessage>(TMessage message) where TMessage : notnull
    {
        if (message is PartitionedOrderMessage order)
        {
            return $"partition-{order.Region.ToLowerInvariant()}";
        }
        return null;
    }
}

public sealed class AuditMiddleware : IMessageMiddleware
{
    public async ValueTask<Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken)
    {
        Console.WriteLine(
            $"[AuditMiddleware] → Before: MessageId={context.Metadata.MessageId}, Type={context.Metadata.MessageType}");

        var result = await next(context, cancellationToken);

        Console.WriteLine(
            $"[AuditMiddleware] ← After: MessageId={context.Metadata.MessageId}, Success={result.IsSuccess}");

        return result;
    }
}

public sealed class CustomBatchTransport : IBatchMessageTransport
{
    private readonly List<(string, ReadOnlyMemory<byte>, TransportMessageMetadata)> _published = new();

    public ValueTask<Result> PublishRawAsync(
        string destination,
        ReadOnlyMemory<byte> payload,
        TransportMessageMetadata metadata,
        CancellationToken cancellationToken = default)
    {
        _published.Add((destination, payload, metadata));
        Console.WriteLine($"[CustomBatchTransport] PublishRawAsync dest={destination} bytes={payload.Length}");
        return ValueTask.FromResult(Result.Success());
    }

    public ValueTask<Result> PublishBatchRawAsync(
        string destination,
        IReadOnlyList<(ReadOnlyMemory<byte> Payload, TransportMessageMetadata Metadata)> batch,
        CancellationToken cancellationToken = default)
    {
        Console.WriteLine($"[CustomBatchTransport] PublishBatchRawAsync dest={destination} count={batch.Count}");
        foreach (var (payload, meta) in batch)
        {
            _published.Add((destination, payload, meta));
        }
        return ValueTask.FromResult(Result.Success());
    }

    public ValueTask<Result> SubscribeAsync(
        string destination,
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler,
        TransportSubscriptionOptions options,
        CancellationToken cancellationToken = default)
    {
        Console.WriteLine($"[CustomBatchTransport] SubscribeAsync dest={destination}");
        return ValueTask.FromResult(Result.Success());
    }

    public ValueTask DisposeAsync()
    {
        _published.Clear();
        return ValueTask.CompletedTask;
    }
}

public sealed class CustomXmlSerializer : IMessageSerializer
{
    private static readonly JsonSerializerOptions SerializerOptions = new JsonSerializerOptions
    {
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        TypeInfoResolver = ShowcaseJsonContext.Default
    };

    public string ContentType => "application/xml";

    public ReadOnlyMemory<byte> Serialize<T>(T message) where T : notnull
    {
        var jsonInfo = (System.Text.Json.Serialization.Metadata.JsonTypeInfo<T>?)SerializerOptions.GetTypeInfo(typeof(T));
        if (jsonInfo is null)
        {
            return System.Text.Encoding.UTF8.GetBytes(message.ToString() ?? string.Empty);
        }
        return JsonSerializer.SerializeToUtf8Bytes(message, jsonInfo);
    }

    public void Serialize<T>(T message, IBufferWriter<byte> writer) where T : notnull
    {
        var bytes = Serialize(message);
        var span = writer.GetSpan(bytes.Length);
        bytes.Span.CopyTo(span);
        writer.Advance(bytes.Length);
    }

    public T Deserialize<T>(ReadOnlyMemory<byte> bytes)
    {
        var jsonInfo = (System.Text.Json.Serialization.Metadata.JsonTypeInfo<T>?)SerializerOptions.GetTypeInfo(typeof(T));
        if (jsonInfo is null)
        {
            throw new InvalidOperationException(
                $"No source-generated JsonTypeInfo for '{typeof(T).Name}'. " +
                "Register the type in ShowcaseJsonContext.");
        }
        var result = JsonSerializer.Deserialize(bytes.Span, jsonInfo);
        return result ?? throw new InvalidOperationException($"Deserialization returned null for {typeof(T).Name}.");
    }

    public object Deserialize(ReadOnlyMemory<byte> bytes, Type messageType)
    {
        var jsonInfo = SerializerOptions.GetTypeInfo(messageType);
        var result = JsonSerializer.Deserialize(bytes.Span, jsonInfo);
        return result ?? throw new InvalidOperationException($"Deserialization returned null for {messageType.Name}.");
    }
}

public sealed class InMemoryDeadLetterQueue : IDeadLetterQueue
{
    private readonly List<(string type, DeadLetterReason reason)> _dlq = new();

    public ValueTask<Result> ForwardToDeadLetterAsync<TMessage>(
        TMessage message,
        DeadLetterReason reason,
        MessageContext? context = null,
        CancellationToken cancellationToken = default) where TMessage : notnull
    {
        _dlq.Add((typeof(TMessage).Name, reason));
        Console.WriteLine(
            $"[InMemoryDLQ] Forwarded {typeof(TMessage).Name} → DLQ. Reason: {reason.ReasonCode}");
        return ValueTask.FromResult(Result.Success());
    }

    public ValueTask<Result> ForwardRawToDeadLetterAsync(
        ReadOnlyMemory<byte> rawPayload,
        DeadLetterReason reason,
        TransportMessageMetadata? metadata = null,
        CancellationToken cancellationToken = default)
    {
        _dlq.Add(("raw", reason));
        Console.WriteLine(
            $"[InMemoryDLQ] Forwarded raw payload ({rawPayload.Length} bytes) → DLQ. Reason: {reason.ReasonCode}");
        return ValueTask.FromResult(Result.Success());
    }

    public int Count => _dlq.Count;
}

public sealed class ShowcaseIdempotencyStore : IIdempotencyStore
{
    private sealed class RecordState
    {
        public Guid OwnerToken { get; set; }
        public int ConcurrencyVersion { get; set; }
        public string Fingerprint { get; set; } = string.Empty;
        public DateTimeOffset ExpiresAtUtc { get; set; }
        public bool IsCompleted { get; set; }
        public CachedIdempotencyResponse? CachedResponse { get; set; }
    }

    private readonly ConcurrentDictionary<string, RecordState> _records = new(StringComparer.Ordinal);
    private readonly Lock _sync = new();

    private static string BuildCompositeKey(Guid tenantId, string scope, IdempotencyKey key) =>
        $"{tenantId:N}:{scope}:{key.Value}";

    public Task<IdempotencyClaimResult> TryAcquireAsync(
        Guid tenantId,
        string scope,
        IdempotencyKey key,
        string fingerprint,
        TimeSpan leaseDuration,
        TimeSpan retentionDuration,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var compositeKey = BuildCompositeKey(tenantId, scope, key);
        var now = DateTimeOffset.UtcNow;

        lock (_sync)
        {
            if (_records.TryGetValue(compositeKey, out var existing))
            {
                if (!string.Equals(existing.Fingerprint, fingerprint, StringComparison.Ordinal))
                {
                    return Task.FromResult(new IdempotencyClaimResult(
                        ClaimResultStatus.FingerprintMismatch,
                        existing.OwnerToken,
                        existing.ConcurrencyVersion,
                        null,
                        existing.Fingerprint));
                }

                if (existing.IsCompleted && existing.ExpiresAtUtc > now)
                {
                    return Task.FromResult(new IdempotencyClaimResult(
                        ClaimResultStatus.CompletedReplay,
                        existing.OwnerToken,
                        existing.ConcurrencyVersion,
                        existing.CachedResponse,
                        existing.Fingerprint));
                }

                if (!existing.IsCompleted && existing.ExpiresAtUtc > now)
                {
                    return Task.FromResult(new IdempotencyClaimResult(
                        ClaimResultStatus.InFlightConflict,
                        existing.OwnerToken,
                        existing.ConcurrencyVersion,
                        null,
                        existing.Fingerprint));
                }

                var newOwner = Guid.CreateVersion7();
                existing.OwnerToken = newOwner;
                existing.ConcurrencyVersion++;
                existing.IsCompleted = false;
                existing.ExpiresAtUtc = now.Add(leaseDuration);
                return Task.FromResult(new IdempotencyClaimResult(
                    ClaimResultStatus.AcquiredStale,
                    newOwner,
                    existing.ConcurrencyVersion,
                    null,
                    existing.Fingerprint));
            }

            var ownerToken = Guid.CreateVersion7();
            _records[compositeKey] = new RecordState
            {
                OwnerToken = ownerToken,
                ConcurrencyVersion = 1,
                Fingerprint = fingerprint,
                ExpiresAtUtc = now.Add(leaseDuration),
                IsCompleted = false
            };

            return Task.FromResult(new IdempotencyClaimResult(
                ClaimResultStatus.AcquiredNew,
                ownerToken,
                1,
                null,
                fingerprint));
        }
    }

    public Task<bool> MarkCompletedAsync(
        Guid tenantId,
        string scope,
        IdempotencyKey key,
        Guid ownerToken,
        int concurrencyVersion,
        int statusCode,
        IReadOnlyDictionary<string, string[]> headers,
        ReadOnlyMemory<byte> responseBody,
        TimeSpan retentionDuration,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var compositeKey = BuildCompositeKey(tenantId, scope, key);

        lock (_sync)
        {
            if (!_records.TryGetValue(compositeKey, out var existing) ||
                existing.OwnerToken != ownerToken ||
                existing.ConcurrencyVersion != concurrencyVersion)
            {
                return Task.FromResult(false);
            }

            existing.IsCompleted = true;
            existing.ConcurrencyVersion++;
            existing.ExpiresAtUtc = DateTimeOffset.UtcNow.Add(retentionDuration);
            existing.CachedResponse = new CachedIdempotencyResponse(statusCode, headers, responseBody);
            return Task.FromResult(true);
        }
    }

    public Task<bool> MarkFailedAsync(
        Guid tenantId,
        string scope,
        IdempotencyKey key,
        Guid ownerToken,
        int concurrencyVersion,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var compositeKey = BuildCompositeKey(tenantId, scope, key);

        lock (_sync)
        {
            if (!_records.TryGetValue(compositeKey, out var existing))
            {
                return Task.FromResult(false);
            }

            if (ownerToken != Guid.Empty && existing.OwnerToken != ownerToken)
            {
                return Task.FromResult(false);
            }

            _records.TryRemove(compositeKey, out _);
            return Task.FromResult(true);
        }
    }

    public Task<int> CleanupExpiredRecordsAsync(
        DateTimeOffset utcNow,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        int removed = 0;

        lock (_sync)
        {
            foreach (var pair in _records)
            {
                if (removed >= batchSize)
                {
                    break;
                }

                if (pair.Value.ExpiresAtUtc <= utcNow && _records.TryRemove(pair.Key, out _))
                {
                    removed++;
                }
            }
        }

        return Task.FromResult(removed);
    }
}
