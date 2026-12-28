// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Threading;
using System.Threading.Channels;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;

public sealed class Level07_Scalability : ILevel
{
    public int LevelNumber => 7;
    public string Title => "Scalability, Batch Transport & Metrics";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L7 — Scalability");

        var subOpts = new TransportSubscriptionOptions
        {
            MaxConcurrency = Environment.ProcessorCount * 4,
            PrefetchCount = 50,
            ConsumerGroup = "payment-processors"
        };
        Console.WriteLine($"[L7-A] MaxConcurrency: {subOpts.MaxConcurrency}");
        Console.WriteLine($"[L7-A] PrefetchCount : {subOpts.PrefetchCount}");
        Console.WriteLine($"[L7-A] ConsumerGroup : {subOpts.ConsumerGroup}");

        var inMemOpts = new InMemoryTransportOptions
        {
            ChannelCapacity = 50_000,
            FullMode = BoundedChannelFullMode.Wait,
            MaxDeliveryAttempts = 3
        };
        Console.WriteLine($"[L7-B] InMemoryTransportOptions.ChannelCapacity    : {inMemOpts.ChannelCapacity}");
        Console.WriteLine($"[L7-B] InMemoryTransportOptions.FullMode           : {inMemOpts.FullMode}");
        Console.WriteLine($"[L7-B] InMemoryTransportOptions.MaxDeliveryAttempts: {inMemOpts.MaxDeliveryAttempts}");

        var batchTransport = new InMemoryMessageTransport();
        var readiness = await batchTransport.CheckReadinessAsync();
        Console.WriteLine($"[L7-C] InMemoryMessageTransport.CheckReadinessAsync    : {readiness.Status} — {readiness.Description}");
        Console.WriteLine($"[L7-C] InMemoryMessageTransport implements IBatchMessageTransport : {batchTransport is IBatchMessageTransport}");
        Console.WriteLine($"[L7-C] InMemoryMessageTransport implements IDeferableMessageTransport: {batchTransport is IDeferableMessageTransport}");
        await batchTransport.PublishBatchRawAsync(
            "showcase.batch.v1",
            new (ReadOnlyMemory<byte>, TransportMessageMetadata)[]
            {
                (new byte[] { 0x7B, 0x7D }, TransportMessageMetadata.Create("showcase.batch.v1"))
            });
        await batchTransport.DisposeAsync();

        var deferTransport = new InMemoryMessageTransport();
        Console.WriteLine($"[L7-D] InMemoryMessageTransport implements IDeferableMessageTransport: {deferTransport is IDeferableMessageTransport}");

        if (deferTransport is IDeferableMessageTransport deferable)
        {
            var deferSerializer = new NativeAotJsonSerializer(ShowcaseJsonContext.Default);
            var deferPayload = deferSerializer.Serialize(new PingMessage("deferred-ping"));
            var deferMeta = TransportMessageMetadata.Create("showcase.ping.v1");

            var deferResult = await deferable.DeferRawAsync(
                "showcase.ping.v1",
                deferPayload,
                deferMeta,
                delay: TimeSpan.Zero,
                cancellationToken: CancellationToken.None);
            ShowcasePrinter.PrintResult("[L7-D] IDeferableMessageTransport.DeferRawAsync (delay=0)", deferResult);
        }

        await deferTransport.DisposeAsync();

        Console.WriteLine($"[L7-E] ActivitySource name : {MessagingDiagnostics.ActivitySourceName}");
        Console.WriteLine($"[L7-E] Meter name          : {MessagingDiagnostics.MeterName}");
        Console.WriteLine($"[L7-E] Version             : {MessagingDiagnostics.Version}");
        Console.WriteLine($"[L7-E] ActivitySource      : {MessagingDiagnostics.ActivitySource.Name}");
        Console.WriteLine($"[L7-E] Meter               : {MessagingDiagnostics.Meter.Name}");
        Console.WriteLine($"[L7-E] MessagesPublished     : {MessagingDiagnostics.MessagesPublished.Name}");
        Console.WriteLine($"[L7-E] MessagesPublishFailed : {MessagingDiagnostics.MessagesPublishFailed.Name}");
        Console.WriteLine($"[L7-E] MessagesReceived      : {MessagingDiagnostics.MessagesReceived.Name}");
        Console.WriteLine($"[L7-E] MessagesFailed        : {MessagingDiagnostics.MessagesFailed.Name}");
        Console.WriteLine($"[L7-E] MessagesDeduplicated  : {MessagingDiagnostics.MessagesDeduplicated.Name}");
        Console.WriteLine($"[L7-E] MessagesDeadLettered  : {MessagingDiagnostics.MessagesDeadLettered.Name}");
        Console.WriteLine($"[L7-E] ProcessingDuration    : {MessagingDiagnostics.ProcessingDuration.Name}");
        Console.WriteLine($"[L7-E] InFlightMessages      : {MessagingDiagnostics.InFlightMessages.Name}");
        Console.WriteLine($"[L7-E] TagMessageType        : {MessagingDiagnostics.TagMessageType} (fallback: {MessagingDiagnostics.UnknownMessageTypeTag})");

        MessagingDiagnostics.IncrementInFlight();
        Console.WriteLine($"[L7-E] InFlightCount (after IncrementInFlight): {MessagingDiagnostics.InFlightCount}");
        MessagingDiagnostics.DecrementInFlight();
        Console.WriteLine($"[L7-E] InFlightCount (after DecrementInFlight): {MessagingDiagnostics.InFlightCount}");

        var metricTags = MessagingDiagnostics.CreateMessageTypeTags("orders.placed.v2");
        Console.WriteLine($"[L7-E] CreateMessageTypeTags count            : {metricTags.Count}");
    }
}
