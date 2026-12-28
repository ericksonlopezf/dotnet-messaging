// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

public sealed class Level03_RealWorldUseCases : ILevel
{
    public int LevelNumber => 3;
    public string Title => "Core Use Cases (Pub/Sub, Send, Batch)";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L3 — Core Use Cases");

        using var app = ShowcasePrinter.BuildMinimalHost(
            s => s.AddMessageHandler<OrderPlacedEventV2, OrderPlacedV2Handler>()
                  .AddMessageHandler<ProcessPaymentCommand, ProcessPaymentHandler>()
                  .AddMessageHandler<InventoryItemUpdatedEvent, InventoryItemUpdatedHandler>()
                  .AddMessageHandler<NotificationMessage, NotificationHandler>()
                  .AddMessageHandler<BatchItemMessage, BatchItemHandler>()
                  .AddMessageHandler<OrderFulfilledEvent, OrderFulfilledHandler>()
        );

        await app.StartAsync();
        var publisher = app.Services.GetRequiredService<IMessagePublisher>();

        var publishOptions = new MessagePublishOptions
        {
            MessageId = Guid.CreateVersion7().ToString("N"),
            CorrelationId = "corr-l3-001",
            CausationId = "caus-showcase",
            TenantId = "tenant-acme",
            PartitionKey = "EU-WEST",
            Destination = null,
            SchemaVersion = 2,
            Headers = new Dictionary<string, string>
            {
                ["X-Region"] = "eu-west-1",
                ["X-Priority"] = "Normal"
            }
        };

        var orderEvent = new OrderPlacedEventV2(
            Guid.NewGuid(), "ORD-L3-001", 799.99m, "EUR", "Mobile-App");

        var r1 = await publisher.PublishAsync(orderEvent, publishOptions);
        ShowcasePrinter.PrintResult("L3-A PublishAsync (with options)", r1);

        var r1b = await publisher.PublishAsync(new NotificationMessage(Guid.NewGuid(), "Hello, World!"));
        ShowcasePrinter.PrintResult("L3-A2 PublishAsync (no options)", r1b);

        var fulfilledEvent = new OrderFulfilledEvent(
            Guid.NewGuid(), "ORD-L3-FULFILLED", 1250.00m);
        var r1c = await publisher.PublishAsync(fulfilledEvent);
        ShowcasePrinter.PrintResult("L3-A3 PublishAsync OrderFulfilledEvent", r1c);

        var sendOptions = new MessageSendOptions
        {
            MessageId = Guid.CreateVersion7().ToString("N"),
            CorrelationId = "corr-l3-002",
            CausationId = "caus-order-service",
            TenantId = "tenant-acme",
            PartitionKey = "payment-shard-1",
            SchemaVersion = 1,
            Headers = new Dictionary<string, string> { ["X-Trace"] = "abc123" }
        };

        var paymentCmd = new ProcessPaymentCommand(
            Guid.NewGuid(), "ORD-L3-001", 799.99m, "EUR");

        var r2 = await publisher.SendAsync(paymentCmd, "payments.process.v1", sendOptions);
        ShowcasePrinter.PrintResult("L3-B SendAsync (with options)", r2);

        var r2b = await publisher.SendAsync(
            new ProcessPaymentCommand(Guid.NewGuid(), "ORD-L3-002", 10m, "USD"),
            "payments.process.v1");
        ShowcasePrinter.PrintResult("L3-B2 SendAsync (no options)", r2b);

        var inventoryBatch = new List<InventoryItemUpdatedEvent>
        {
            new("SKU-001", 100, 29.99m),
            new("SKU-002",  50, 49.99m),
            new("SKU-003", 200,  9.99m),
        };

        var r3 = await publisher.PublishBatchAsync(inventoryBatch);
        ShowcasePrinter.PrintResult("L3-C PublishBatchAsync", r3);

        var r3b = await publisher.PublishBatchAsync(
            inventoryBatch,
            new MessagePublishOptions { TenantId = "tenant-acme" });
        ShowcasePrinter.PrintResult("L3-C2 PublishBatchAsync (with options)", r3b);

        var commandBatch = new List<BatchItemMessage>
        {
            new(Guid.NewGuid(), "process-a"),
            new(Guid.NewGuid(), "process-b"),
        };

        var r4 = await publisher.SendBatchAsync(commandBatch, "batch.items.v1");
        ShowcasePrinter.PrintResult("L3-D SendBatchAsync", r4);

        var r4b = await publisher.SendBatchAsync(
            commandBatch,
            "batch.items.v1",
            new MessageSendOptions { CorrelationId = "corr-batch-001" });
        ShowcasePrinter.PrintResult("L3-D2 SendBatchAsync (with options)", r4b);

        var envelope = MessageEnvelope<NotificationMessage>.Create(
            payload: new NotificationMessage(Guid.NewGuid(), "Envelope demo"),
            messageType: "notifications.v1",
            correlationId: "corr-env-001",
            causationId: "caus-env-source",
            tenantId: "tenant-acme",
            partitionKey: "shard-1",
            schemaVersion: 2);

        var envelopeWithHeaders = MessageEnvelope<NotificationMessage>.Create(
            payload: new NotificationMessage(Guid.NewGuid(), "Envelope explicit id"),
            messageType: "notifications.v1",
            correlationId: "corr-env-002",
            causationId: "caus-env-source",
            traceParent: null,
            tenantId: "tenant-acme",
            partitionKey: "shard-2",
            schemaVersion: 2,
            headers: new Dictionary<string, string> { ["X-Env"] = "v2" },
            messageId: Guid.CreateVersion7().ToString("N"));
        Console.WriteLine($"[L3-E] Envelope (explicit id) MessageId: {envelopeWithHeaders.Metadata.MessageId}");

        Console.WriteLine($"[L3-E] Envelope MessageId : {envelope.Metadata.MessageId}");
        Console.WriteLine($"[L3-E] Envelope MessageType: {envelope.Metadata.MessageType}");
        Console.WriteLine($"[L3-E] Envelope SchemaVersion: {envelope.Metadata.SchemaVersion}");
        Console.WriteLine($"[L3-E] Envelope ContentType: {envelope.Metadata.ContentType}");

        var metadata = TransportMessageMetadata.Create(
            messageType: "orders.placed.v2",
            correlationId: "corr-meta-001",
            causationId: "caus-meta-source",
            tenantId: "tenant-acme",
            partitionKey: "EU",
            schemaVersion: 2,
            headers: new Dictionary<string, string> { ["X-Custom"] = "yes" });

        var explicitMetadata = TransportMessageMetadata.Create(
            messageType: "orders.placed.v2",
            correlationId: "corr-meta-002",
            causationId: "caus-meta-source",
            traceParent: null,
            tenantId: "tenant-acme",
            partitionKey: "EU",
            schemaVersion: 2,
            headers: new Dictionary<string, string> { ["X-Custom"] = "yes" },
            messageId: "deterministic-msg-001");
        Console.WriteLine($"[L3-F] Explicit Metadata.MessageId: {explicitMetadata.MessageId}");
        Console.WriteLine($"[L3-F] MessageIdGenerator sample  : {TransportMessageMetadata.MessageIdGenerator()}");

        Console.WriteLine($"[L3-F] Metadata.MessageId       : {metadata.MessageId}");
        Console.WriteLine($"[L3-F] Metadata.Timestamp       : {metadata.Timestamp:O}");
        Console.WriteLine($"[L3-F] Metadata.CorrelationId   : {metadata.CorrelationId}");
        Console.WriteLine($"[L3-F] Metadata.TenantId        : {metadata.TenantId}");
        Console.WriteLine($"[L3-F] Metadata.PartitionKey    : {metadata.PartitionKey}");
        Console.WriteLine($"[L3-F] Metadata.CausationId     : {metadata.CausationId}");
        Console.WriteLine($"[L3-F] Metadata.SchemaVersion   : {metadata.SchemaVersion}");
        Console.WriteLine($"[L3-F] Metadata.ContentType     : {metadata.ContentType}");

        await app.StopAsync();
    }
}
