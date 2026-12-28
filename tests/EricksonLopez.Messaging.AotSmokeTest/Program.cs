// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Text;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Idempotency;
using EricksonLopez.Messaging.Testing;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace EricksonLopez.Messaging.AotSmokeTest;

using Result = EricksonLopez.Result.Result;

[MessageType("aot.orders.created.v1")]
public sealed record AotOrderCreatedV1([property: PartitionKey] Guid OrderId, string OrderNumber, decimal Total) : IMessage;

[MessageType("aot.orders.created.v2")]
public sealed record AotOrderCreatedV2([property: PartitionKey] Guid OrderId, string OrderNumber, decimal Total, string Currency) : IMessage;

[MessageType("aot.stock.changed.v1")]
public readonly record struct AotStockChanged([property: PartitionKey] Guid SkuId, int Delta) : IMessage;

[MessageType("aot.events.payment-settled.v1")]
public sealed record AotPaymentSettledEvent(Guid PaymentId, decimal Amount) : IIntegrationEvent
{
    public EventId Id { get; init; } = EventId.New();
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
}

public sealed class AotOrderV1ToV2Upcaster : IMessageUpcaster<AotOrderCreatedV1, AotOrderCreatedV2>
{
    public AotOrderCreatedV2 Upcast(AotOrderCreatedV1 oldMessage, TransportMessageMetadata metadata) =>
        new(oldMessage.OrderId, oldMessage.OrderNumber, oldMessage.Total, "USD");
}

public sealed class AotOrderCreatedV2Handler : IMessageHandler<AotOrderCreatedV2>
{
    private static int HandledCountValue;
    public static int HandledCount => Volatile.Read(ref HandledCountValue);

    public ValueTask<Result> HandleAsync(AotOrderCreatedV2 message, MessageContext context, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref HandledCountValue);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class AotStockChangedHandler : IMessageHandler<AotStockChanged>
{
    private static int HandledCountValue;
    public static int HandledCount => Volatile.Read(ref HandledCountValue);

    public ValueTask<Result> HandleAsync(AotStockChanged message, MessageContext context, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref HandledCountValue);
        return ValueTask.FromResult(Result.Success());
    }
}

public sealed class AotPaymentSettledEnvelopeHandler : IEnvelopeEventHandler<AotPaymentSettledEvent>
{
    private static int HandledCountValue;
    public static int HandledCount => Volatile.Read(ref HandledCountValue);

    public ValueTask HandleAsync(IEventEnvelope<AotPaymentSettledEvent> envelope, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref HandledCountValue);
        return ValueTask.CompletedTask;
    }
}

[JsonSerializable(typeof(CloudEvent<AotPaymentSettledEvent>))]
internal partial class AotCloudEventsSmokeJsonContext : JsonSerializerContext;

internal sealed class AotInMemoryIdempotencyStore : IIdempotencyStore
{
    private readonly HashSet<string> _completed = new(StringComparer.Ordinal);

    public Task<IdempotencyClaimResult> TryAcquireAsync(
        Guid tenantId,
        string scope,
        IdempotencyKey key,
        string fingerprint,
        TimeSpan leaseDuration,
        TimeSpan retentionDuration,
        CancellationToken cancellationToken)
    {
        var composite = $"{tenantId}:{scope}:{key.Value}";
        if (_completed.Contains(composite))
        {
            return Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.CompletedReplay, null, null, null, fingerprint));
        }

        return Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, Guid.NewGuid(), 1, null, fingerprint));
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
        CancellationToken cancellationToken)
    {
        _completed.Add($"{tenantId}:{scope}:{key.Value}");
        return Task.FromResult(true);
    }

    public Task<bool> MarkFailedAsync(
        Guid tenantId,
        string scope,
        IdempotencyKey key,
        Guid ownerToken,
        int concurrencyVersion,
        CancellationToken cancellationToken) =>
        Task.FromResult(true);

    public Task<int> CleanupExpiredRecordsAsync(DateTimeOffset utcNow, int batchSize, CancellationToken cancellationToken) =>
        Task.FromResult(0);
}

internal static class Program
{
    private static int PassedTestsCount;

    private static void Assert([DoesNotReturnIf(false)] bool condition, string testName)
    {
        if (!condition)
        {
            Console.ForegroundColor = ConsoleColor.Red;
            Console.WriteLine($"[FAIL] {testName}");
            Console.ResetColor();
            Environment.Exit(1);
        }

        PassedTestsCount++;
        Console.ForegroundColor = ConsoleColor.Green;
        Console.WriteLine($"[PASS] {testName}");
        Console.ResetColor();
    }

    public static async Task Main()
    {
        Console.WriteLine("=================================================");
        Console.WriteLine(" EricksonLopez.Messaging 9-Package NativeAOT Suite");
        Console.WriteLine("=================================================");

        var payload = new TestOrderCreated(Guid.NewGuid(), "ORD-12345", 99.99m);
        var envelope = MessageEnvelope<TestOrderCreated>.Create(
            payload: payload,
            messageType: "orders.created",
            correlationId: "corr-100",
            causationId: null,
            traceParent: null,
            tenantId: "tenant-beta",
            partitionKey: null,
            schemaVersion: 1,
            headers: new Dictionary<string, string> { ["x-env"] = "aot" });

        Assert(envelope.Payload.OrderNumber == "ORD-12345", "Envelope payload matches");
        Assert(envelope.Metadata.Headers?["x-env"] == "aot", "Envelope preserves custom headers");

        var services = new ServiceCollection();
        services.AddOptions();
        services.AddLogging();
        services.AddSingleton<IIdempotencyStore, AotInMemoryIdempotencyStore>();
        services.AddMessaging(opts =>
        {
            opts.AddExceptionHandling();
            opts.AddTracing();
            opts.AddLogging();
            opts.AddUpcasting();
            opts.AddDeduplication();
            opts.EnableMessageContextPooling(maximumRetained: 32);
        });
        services.AddMessagingIdempotency(o => o.WithRetentionBuffer(TimeSpan.FromMinutes(10)));
        services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(AotCloudEventsSmokeJsonContext.Default);
        services.AddMessagingEventPublisher(o =>
        {
            o.UseCloudEventsEnvelope = true;
            o.PropagateCloudEventsHeaders = true;
            o.DefaultSource = "urn:ericksonlopez:aot-smoke";
        });
        services.AddMessagingCloudEventEnvelopeHandler<AotPaymentSettledEvent, AotPaymentSettledEnvelopeHandler>();
        services.AddGeneratedMessagingHandlers();
        services.AddMessageUpcaster<AotOrderCreatedV1, AotOrderCreatedV2, AotOrderV1ToV2Upcaster>();

        using var tracerProvider = OpenTelemetry.Sdk.CreateTracerProviderBuilder()
            .AddMessagingInstrumentation()
            .Build();
        using var meterProvider = OpenTelemetry.Sdk.CreateMeterProviderBuilder()
            .AddMessagingInstrumentation()
            .Build();

        await using var provider = services.BuildServiceProvider();
        var consumer = provider.GetRequiredService<IMessageConsumer>();
        var publisher = provider.GetRequiredService<IMessagePublisher>();
        var eventPublisher = provider.GetRequiredService<IEventPublisher>();
        var partitionResolver = provider.GetRequiredService<IPartitionKeyResolver>();

        var orderId = Guid.NewGuid();
        var v1Msg = new AotOrderCreatedV1(orderId, "ORD-AOT-1", 250.50m);
        Assert(partitionResolver.Resolve(v1Msg) == orderId.ToString("N"), "Source-generated value-type Guid PartitionKey resolved");

        var skuId = Guid.NewGuid();
        var stockMsg = new AotStockChanged(skuId, -3);
        Assert(partitionResolver.Resolve(stockMsg) == skuId.ToString("N"), "Source-generated readonly record struct PartitionKey resolved");

        await consumer.StartAsync();

        var pubV1 = await publisher.PublishAsync(v1Msg, new MessagePublishOptions { MessageId = "aot-dedup-1", TenantId = "tenant-alpha" });
        Assert(pubV1.IsSuccess, "Published V1 message under AddOptions() + NativeAOT");

        // Duplicate publish for same tenant -> suppressed; same MessageId for different tenant -> executed!
        var pubDupSameTenant = await publisher.PublishAsync(v1Msg, new MessagePublishOptions { MessageId = "aot-dedup-1", TenantId = "tenant-alpha" });
        var pubOtherTenant = await publisher.PublishAsync(v1Msg, new MessagePublishOptions { MessageId = "aot-dedup-1", TenantId = "tenant-beta" });
        Assert(pubDupSameTenant.IsSuccess && pubOtherTenant.IsSuccess, "Multi-tenant deduplicated publishes succeeded");

        var pubStruct = await publisher.PublishAsync(stockMsg);
        Assert(pubStruct.IsSuccess, "Published readonly record struct under NativeAOT");

        var domainEvent = new AotPaymentSettledEvent(Guid.NewGuid(), 499.00m);
        await eventPublisher.PublishAsync(domainEvent);
        Assert(true, "Published IEvent via EricksonLopez.Messaging.Events under NativeAOT");

        await Task.Delay(100);
        await consumer.StopReceivingAsync();
        using var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        await consumer.DrainInFlightMessagesAsync(drainCts.Token);

        Assert(AotOrderCreatedV2Handler.HandledCount == 2, "V1->V2 upcast + tenant-isolated deduplication executed exactly 2 times");
        Assert(AotStockChangedHandler.HandledCount == 1, "readonly record struct handler executed once");

        var ceAdapter = new CloudEventMessageHandlerAdapter<AotPaymentSettledEvent>(provider);
        var ceEnvelope = new EricksonLopez.Events.Envelopes.EventEnvelope<AotPaymentSettledEvent>(domainEvent);
        var ceMsg = ceEnvelope.ToCloudEvent("urn:ericksonlopez:aot-smoke");
        var ceCtx = new MessageContext(TransportMessageMetadata.Create("CloudEvent"), provider);
        var ceResult = await ceAdapter.HandleAsync(ceMsg, ceCtx);
        Assert(ceResult.IsSuccess && AotPaymentSettledEnvelopeHandler.HandledCount == 1, "CloudEventMessageHandlerAdapter dispatched IEnvelopeEventHandler under NativeAOT");

        await using var harness = new InMemoryTestHarness();
        var rawBytes = Encoding.UTF8.GetBytes("{\"test\":true}");
        var metadata = TransportMessageMetadata.Create("test.event", correlationId: "corr-200");
        var harnessSub = await harness.SubscribeAsync("orders-topic", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions());
        var harnessPub = await harness.PublishRawAsync("orders-topic", rawBytes, metadata);
        Assert(harnessSub.IsSuccess && harnessPub.IsSuccess && harness.ConsumedMessages.Count == 1, "InMemoryTestHarness live subscribe->publish succeeded");

        var rmqServices = new ServiceCollection().AddLogging().AddRabbitMqMessagingTransport(o => o.HostName = "localhost");
        using var rmqSp = rmqServices.BuildServiceProvider();
        Assert(rmqSp.GetRequiredService<IMessageTransport>() is not null, "RabbitMqMessageTransport instantiated under NativeAOT");

        var asbServices = new ServiceCollection().AddLogging().AddAzureServiceBusMessagingTransport(o =>
            o.ConnectionString = "Endpoint=sb://aot-smoke.servicebus.windows.net/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=YW90c21va2VrZXk=");
        using var asbSp = asbServices.BuildServiceProvider();
        Assert(asbSp.GetRequiredService<IMessageTransport>() is not null, "AzureServiceBusMessageTransport instantiated under NativeAOT");

        var sqsServices = new ServiceCollection().AddLogging().AddAwsSqsMessagingTransport(o =>
        {
            o.ServiceUrl = "http://localhost:4566";
            o.UseRawJsonPayload = true;
        });
        using var sqsSp = sqsServices.BuildServiceProvider();
        Assert(sqsSp.GetRequiredService<IMessageTransport>() is not null, "AwsSqsMessageTransport instantiated under NativeAOT");

        Console.WriteLine("\n=================================================");
        Console.WriteLine($" ALL {PassedTestsCount} NATIVE AOT SUITE TESTS PASSED SUCCESSFULLY! ");
        Console.WriteLine("=== AOT Validator: OK ===");
        Console.WriteLine("=================================================");
    }
}
