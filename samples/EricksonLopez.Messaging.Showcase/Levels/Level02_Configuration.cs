// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Idempotency;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace EricksonLopez.Messaging.Showcase.Levels;

public sealed class Level02_Configuration : ILevel
{
    public int LevelNumber => 2;
    public string Title => "Full Configuration & Options";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L2 — Full Configuration");

        var builder = Host.CreateApplicationBuilder();

        builder.Services.AddMessaging(opts =>
        {
            opts.AddCircuitBreaker(cb =>
            {
                cb.FailureThreshold = 3;
                cb.BreakDuration = TimeSpan.FromSeconds(10);
                cb.SamplingDuration = TimeSpan.FromSeconds(30);
                cb.TimeProvider = TimeProvider.System;
            });

            opts.AddHandlerTimeout(TimeSpan.FromSeconds(5));

            opts.AddHandlerTimeout(o =>
            {
                o.Timeout = TimeSpan.FromSeconds(8);
                o.TimeProvider = TimeProvider.System;
            });

            opts.AddRetry(r =>
            {
                r.MaxRetries = 5;
                r.InitialDelay = TimeSpan.FromMilliseconds(200);
                r.MaxDelay = TimeSpan.FromSeconds(30);
                r.ShouldRetry = err => err.Code != "Messaging.HandlerNotFound";
                r.TimeProvider = TimeProvider.System;
            });

            opts.AddUpcasting();

            opts.AddDeduplication(d =>
            {
                d.Expiration = TimeSpan.FromMinutes(5);
                d.Enabled = true;
                d.MaxCapacity = 50_000;
                d.RejectInFlightDuplicates = true;
            });

            opts.ConfigureConsumer(c =>
            {
                c.MaxConcurrency = 4;
                c.PrefetchCount = 10;
                c.UnhandledFailureAckResult = TransportAckResult.DeadLetter;
                c.NonRetryableFailureAckResult = TransportAckResult.Ack;
                c.ShouldDeadLetter = err => err.Code != "Transient.RetryOnly";
                c.CustomDeadLetterAckResult = TransportAckResult.Ack;
            });

            opts.EnableMessageContextPooling(maximumRetained: 2048);

            opts.AddMiddleware<AuditMiddleware>();
        });

        var builder2 = Host.CreateApplicationBuilder();
        builder2.Services.AddMessaging(opts2 =>
        {
            opts2.AddTracing();
            opts2.AddLogging();
            opts2.AddExceptionHandling();
        });
        builder2.Services.AddMessagingIdempotency(idemp =>
        {
            idemp.WithScope("orders.deduplication")
                 .WithTenantId(Guid.Parse("11111111-1111-1111-1111-111111111111"))
                 .WithRetentionBuffer(TimeSpan.FromMinutes(10))
                 .WithFingerprintProvider(messageId => $"fp:{messageId}");
        });
        builder2.Services.AddMessagingHealthCheck(hc =>
        {
            hc.Mode = MessagingHealthCheckMode.Auto;
            hc.RequirePublisher = true;
            hc.ValidateTransportReadiness = true;
        });
        builder2.Services.AddMessagingLivenessCheck(hc => hc.RequirePublisher = false);
        builder2.Services.AddMessagingReadinessCheck(hc => hc.ValidateTransportReadiness = true);
        using var app2b = builder2.Build();
        Console.WriteLine("[L2-B] AddTracing() + AddLogging() + AddExceptionHandling() + AddMessagingIdempotency() + Liveness/Readiness checks — builder calls OK.");

        builder.Services.AddMessagingHealthCheck();
        builder.Services.AddSingleton<System.Text.Json.Serialization.Metadata.IJsonTypeInfoResolver>(ShowcaseJsonContext.Default);

        builder.Services.AddMessageHandler<OrderPlacedEventV1, OrderPlacedV1Handler>();
        builder.Services.AddMessageHandler<OrderPlacedEventV2, OrderPlacedV2Handler>();
        builder.Services.AddMessageHandler<ProcessPaymentCommand, ProcessPaymentHandler>();
        builder.Services.AddMessageHandler<InventoryItemUpdatedEvent, InventoryItemUpdatedHandler>();
        builder.Services.AddMessageHandler<ValidateCustomerMessage, ValidateCustomerHandler>();
        builder.Services.AddMessageHandler<PingMessage, PingHandler>();
        builder.Services.AddMessageHandler<BatchItemMessage, BatchItemHandler>();
        builder.Services.AddMessageHandler<NotificationMessage, NotificationHandler>();
        builder.Services.AddMessageHandler<ScheduledReportMessage, ScheduledReportHandler>();

        builder.Services.AddMessageUpcaster<OrderPlacedEventV1, OrderPlacedEventV2, OrderPlacedUpcaster>();

        builder.Services.AddOpenTelemetry()
            .WithTracing(t =>
            {
                t.AddMessagingInstrumentation();
                t.AddConsoleExporter();
            })
            .WithMetrics(m =>
            {
                m.AddMessagingInstrumentation();
                m.AddConsoleExporter();
            });

        using var app = builder.Build();

        var healthCheck = app.Services.GetRequiredService<IHealthCheck>();
        var healthResult = await healthCheck.CheckHealthAsync(new HealthCheckContext());
        Console.WriteLine($"[L2] Health: {healthResult.Status} — {healthResult.Description}");

        var inMemOpts = new InMemoryTransportOptions
        {
            ChannelCapacity = 10_000,
            FullMode = System.Threading.Channels.BoundedChannelFullMode.Wait,
            MaxDeliveryAttempts = 5
        };
        Console.WriteLine($"[L2] InMemoryTransportOptions.ChannelCapacity: {inMemOpts.ChannelCapacity}, FullMode: {inMemOpts.FullMode}, MaxDeliveryAttempts: {inMemOpts.MaxDeliveryAttempts}");

        // Native AOT JsonSerializerContext verification
        var aotSerializer = new EricksonLopez.Messaging.Serialization.NativeAotJsonSerializer(ShowcaseJsonContext.Default);
        var aotBytes = aotSerializer.Serialize(new PingMessage("aot-config-check"));
        var aotDecoded = aotSerializer.Deserialize<PingMessage>(aotBytes);
        Console.WriteLine($"[L2] NativeAotJsonSerializer + ShowcaseJsonContext roundtrip: {aotDecoded.Payload}");

        var subOpts = new TransportSubscriptionOptions
        {
            MaxConcurrency = Environment.ProcessorCount * 2,
            PrefetchCount = 20,
            ConsumerGroup = "showcase-group"
        };
        Console.WriteLine($"[L2] TransportSubscriptionOptions.MaxConcurrency: {subOpts.MaxConcurrency}");
        Console.WriteLine($"[L2] TransportSubscriptionOptions.ConsumerGroup  : {subOpts.ConsumerGroup}");

        await app.StartAsync();
        await app.StopAsync();
    }
}
