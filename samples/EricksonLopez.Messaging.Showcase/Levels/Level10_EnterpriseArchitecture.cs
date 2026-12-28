// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Testing;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace EricksonLopez.Messaging.Showcase.Levels;

public sealed class Level10_EnterpriseArchitecture : ILevel
{
    public int LevelNumber => 10;
    public string Title => "Enterprise Architecture & Test Harness";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L10 — Enterprise Patterns");

        Console.WriteLine("[L10-A] OpenTelemetry setup (Tracing + Metrics):");

        var healthCheck = new MessagingHealthCheck(publisher: null);
        var healthDegraded = await healthCheck.CheckHealthAsync(new HealthCheckContext());
        Console.WriteLine($"[L10-B] MessagingHealthCheck (no publisher): {healthDegraded.Status}");

        using var app = ShowcasePrinter.BuildMinimalHost();
        await app.StartAsync();
        var pub = app.Services.GetRequiredService<IMessagePublisher>();
        var healthOk = new MessagingHealthCheck(pub);
        var healthOkResult = await healthOk.CheckHealthAsync(new HealthCheckContext());
        Console.WriteLine($"[L10-B] MessagingHealthCheck (with publisher): {healthOkResult.Status}");

        Console.WriteLine("[L10-C] Schema evolution:");
        var upcaster = new OrderPlacedUpcaster();
        var v1Message = new OrderPlacedEventV1(Guid.NewGuid(), "ORD-LEGACY-001", 299.00m);
        var v2Message = upcaster.Upcast(
            v1Message,
            TransportMessageMetadata.Create("orders.placed.v1"));

        Console.WriteLine($"[L10-C] Upcasted: {v1Message.OrderNumber} → V2 Currency={v2Message.Currency}, Channel={v2Message.Channel}");

        Console.WriteLine("[L10-D] [PartitionKey] attribute marks a property for partitioned routing.");
        IPartitionKeyResolver partitionResolver = new CustomOrderPartitionKeyResolver();
        var partitionedMsg = new PartitionedOrderMessage(Guid.NewGuid(), "EU-CENTRAL");
        var resolvedKey = partitionResolver.Resolve(partitionedMsg);
        Console.WriteLine($"[L10-D] IPartitionKeyResolver resolved: key='{resolvedKey}' for order {partitionedMsg.OrderId}");

        var harness = new InMemoryTestHarness();
        var testMeta = TransportMessageMetadata.Create("ping.v1");
        var testPayload = new byte[] { 0x7B, 0x7D };

        await harness.PublishRawAsync("ping.v1", testPayload, testMeta);
        Console.WriteLine($"[L10-E] Harness published count     : {harness.PublishedMessages.Count}");
        Console.WriteLine($"[L10-E] Harness.Contains('ping.v1'): {harness.PublishedMessages.Contains("ping.v1")}");

        foreach (var msg in harness.PublishedMessages.OfType("ping.v1"))
        {
            var (pDest, pPayload, pMeta) = msg;
            Console.WriteLine($"[L10-E] PublishedMessage: Destination={pDest}, Payload.Length={pPayload.Length}, Type={pMeta.MessageType}");
        }

        var arrived = await harness.WaitUntilPublishedAsync(
            "ping.v1", timeout: TimeSpan.FromMilliseconds(100));
        Console.WriteLine($"[L10-E] WaitUntilPublishedAsync ('ping.v1'): {arrived}");

        var subOptions = new TransportSubscriptionOptions();
        await harness.SubscribeAsync(
            "ping.v1",
            (payload, meta, ct) => ValueTask.FromResult(TransportAckResult.Ack),
            subOptions);
        Console.WriteLine($"[L10-E] Consumed count      : {harness.ConsumedMessages.Count}");
        Console.WriteLine($"[L10-E] AnySucceeded('ping.v1'): {harness.ConsumedMessages.AnySucceeded("ping.v1")}");

        foreach (var msg in harness.ConsumedMessages.OfType("ping.v1"))
        {
            var (cDest, cPayload, cMeta, cSucc) = msg;
            Console.WriteLine($"[L10-E] ConsumedMessage: Destination={cDest}, Succeeded={cSucc}, Payload.Length={cPayload.Length}");
        }

        var consumed = await harness.WaitUntilConsumedAsync(
            "ping.v1", timeout: TimeSpan.FromMilliseconds(100));
        Console.WriteLine($"[L10-E] WaitUntilConsumedAsync('ping.v1'): {consumed}");

        await harness.DisposeAsync();

        await app.StopAsync();
    }
}
