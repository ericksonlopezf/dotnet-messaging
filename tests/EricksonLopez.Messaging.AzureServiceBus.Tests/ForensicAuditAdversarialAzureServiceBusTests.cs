// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.AzureServiceBus.Tests.Common;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.AzureServiceBus;
using global::Azure.Messaging.ServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Messaging.AzureServiceBus.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialAzureServiceBusTests
{
    [Fact]
    public async Task PublishBatchRawAsync_WhenBatchExceedsSingleAmqpFrame_SplitsAcrossMultipleServiceBusMessageBatchesAndDetectsOversizedSingleItem()
    {
        // Covers ELM-ADV-075 & INV-18
        var client = Substitute.For<ServiceBusClient>();
        var sender = Substitute.For<ServiceBusSender>();
        client.CreateSender("orders-topic").Returns(sender);

        var sentBatchCounts = new List<int>();
        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var backingList = new List<ServiceBusMessage>();
                return ValueTask.FromResult(ServiceBusModelFactory.ServiceBusMessageBatch(
                    8_192L,
                    backingList,
                    new CreateMessageBatchOptions(),
                    msg =>
                    {
                        // ServiceBusModelFactory appends msg to backingList automatically when callback returns true
                        return msg.Body.ToMemory().Length <= 8_000 && backingList.Count < 3;
                    }));
            });

        await sender.SendMessagesAsync(
            Arg.Do<ServiceBusMessageBatch>(b => sentBatchCounts.Add(b.Count)),
            Arg.Any<CancellationToken>());

        await using var transport = new AzureServiceBusMessageTransport(client: client);

        // 8 messages with frame capacity of 3 per batch -> 3 + 3 + 2 = 3 frame-safe AMQP batches
        var batch = Enumerable.Range(0, 8)
            .Select(i => ((ReadOnlyMemory<byte>)new byte[1024], TransportMessageMetadata.Create("orders.v1")))
            .ToList();

        var res = await transport.PublishBatchRawAsync("orders-topic", batch);
        res.IsSuccess.Should().BeTrue();
        sentBatchCounts.Should().Equal(3, 3, 2);

        // Single oversized message (> 8 KB) fails cleanly with AzureServiceBus.MessageTooLarge
        var oversized = new[] { ((ReadOnlyMemory<byte>)new byte[10_000], TransportMessageMetadata.Create("orders.v1")) };
        var oversizedRes = await transport.PublishBatchRawAsync("orders-topic", oversized);
        oversizedRes.IsFailure.Should().BeTrue();
        oversizedRes.Error.Code.Should().Be("AzureServiceBus.MessageTooLarge");
    }

    [Fact]
    public async Task AzureServiceBusTransport_TopicSubscriptionSessionIdAndSecretRedaction_EnforcesContracts()
    {
        // Covers ELM-ADV-077, ELM-ADV-078, ELM-ADV-083, ELM-ADV-084, ELM-ADV-089
        var client = Substitute.For<ServiceBusClient>();
        var sender = Substitute.For<ServiceBusSender>();
        var processor = Substitute.For<ServiceBusProcessor>();

        client.CreateSender("orders-topic").Returns(sender);
        client.CreateProcessor("orders-topic", "billing-sub", Arg.Any<ServiceBusProcessorOptions>()).Returns(processor);

        ServiceBusMessage? capturedMsg = null;
        await sender.SendMessageAsync(Arg.Do<ServiceBusMessage>(m => capturedMsg = m), Arg.Any<CancellationToken>());

        var transport = new AzureServiceBusMessageTransport(
            options: Options.Create(new AzureServiceBusTransportOptions { UseSessions = true }),
            client: client);

        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Healthy);

        var meta = new TransportMessageMetadata(
            MessageId: "asb-1",
            MessageType: "orders.v1",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-1",
            TenantId: "real-tenant",
            PartitionKey: "session-42",
            Headers: new Dictionary<string, string> { ["tenant-id"] = "forged-tenant", ["x-app"] = "erp" });

        // Publishing to "orders-topic/Subscriptions/billing-sub" routes sender to "orders-topic"
        var pubRes = await transport.PublishRawAsync("orders-topic/Subscriptions/billing-sub", Encoding.UTF8.GetBytes("{}"), meta);
        pubRes.IsSuccess.Should().BeTrue();
        capturedMsg.Should().NotBeNull();
        capturedMsg!.PartitionKey.Should().Be("session-42");
        capturedMsg.SessionId.Should().Be("session-42");
        capturedMsg.ApplicationProperties["tenant-id"].Should().Be("real-tenant");
        capturedMsg.ApplicationProperties["x-app"].Should().Be("erp");

        // Subscribing to "orders-topic/Subscriptions/billing-sub" calls CreateProcessor(topicName, subscriptionName, ...)
        var subRes = await transport.SubscribeAsync(
            "orders-topic/Subscriptions/billing-sub",
            (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack),
            new TransportSubscriptionOptions());
        subRes.IsSuccess.Should().BeTrue();
        client.Received(1).CreateProcessor("orders-topic", "billing-sub", Arg.Any<ServiceBusProcessorOptions>());

        // Simulate MessageLockLost on CompleteMessageAsync -> must be contained without throwing
        var processField = typeof(ServiceBusProcessor).GetField("_processMessageAsync", BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.FlattenHierarchy)!;
        var processHandler = (Func<ProcessMessageEventArgs, Task>)processField.GetValue(processor)!;
        var receiver = Substitute.For<ServiceBusReceiver>();
        receiver.CompleteMessageAsync(Arg.Any<ServiceBusReceivedMessage>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new ServiceBusException("Lock expired", ServiceBusFailureReason.MessageLockLost));

        var received = ServiceBusModelFactory.ServiceBusReceivedMessage(body: new BinaryData("{}"));
        var eventArgs = AzureServiceBusTestFactory.CreateProcessMessageEventArgs(received, receiver, CancellationToken.None);
        var lockLostAct = async () => await processHandler(eventArgs);
        await lockLostAct.Should().NotThrowAsync();

        // Secret redaction on failure
        sender.SendMessageAsync(Arg.Any<ServiceBusMessage>(), Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("Auth failed for Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=SuperSecretSasKey999="));
        var failRes = await transport.PublishRawAsync("orders-topic", new byte[] { 1 }, meta);
        failRes.IsFailure.Should().BeTrue();
        failRes.Error.Description.Should().NotContain("SuperSecretSasKey999");

        await transport.DisposeAsync();
        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Unhealthy);
    }

    [Fact]
    public async Task AzureServiceBusTransport_ReadinessDeferClampingAndDiForwarding_SatisfyContractInvariants()
    {
        // 1) Constructor with ConnectionString + DI registration removing prior transports and forwarding IMessageTransport, IBatchMessageTransport, IDeferableMessageTransport, ITransportReadinessCheck
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddSingleton(Substitute.For<IBatchMessageTransport>());
        services.AddSingleton(Substitute.For<IDeferableMessageTransport>());
        services.AddSingleton(Substitute.For<ITransportReadinessCheck>());
        services.AddSingleton(new AzureServiceBusMessageTransport(client: Substitute.For<ServiceBusClient>()));
        services.AddAzureServiceBusMessagingTransport(o =>
            o.ConnectionString = "Endpoint=sb://unit-test.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=YWJjMTIz;");
        services.Count(d => d.ServiceType == typeof(IBatchMessageTransport)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(IDeferableMessageTransport)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(ITransportReadinessCheck)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(AzureServiceBusMessageTransport)).Should().Be(1);
        await using (var sp = services.BuildServiceProvider())
        {
            var asb = sp.GetRequiredService<AzureServiceBusMessageTransport>();
            sp.GetRequiredService<IMessageTransport>().Should().BeSameAs(asb);
            sp.GetRequiredService<IBatchMessageTransport>().Should().BeSameAs(asb);
            sp.GetRequiredService<IDeferableMessageTransport>().Should().BeSameAs(asb);
            sp.GetRequiredService<ITransportReadinessCheck>().Should().BeSameAs(asb);

            var healthy = await asb.CheckReadinessAsync();
            healthy.Status.Should().Be(HealthStatus.Healthy);
            healthy.Description.Should().Be("Azure Service Bus client is active and ready.");

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await ((Func<Task>)(async () => await asb.CheckReadinessAsync(cts.Token))).Should().ThrowAsync<OperationCanceledException>();
        }

        // 2) DeferRawAsync positive vs negative delay clamping + malformed "/Subscriptions/" topic format fallback + options.SubscriptionName + oversized 2nd message in batch
        var client = Substitute.For<ServiceBusClient>();
        var sender = Substitute.For<ServiceBusSender>();
        client.CreateSender(Arg.Any<string>()).Returns(sender);
        client.CreateProcessor("topic-via-opts", "sub-via-opts", Arg.Any<ServiceBusProcessorOptions>()).Returns(_ => Substitute.For<ServiceBusProcessor>());
        client.CreateProcessor("/Subscriptions/no-topic", Arg.Any<ServiceBusProcessorOptions>()).Returns(_ => Substitute.For<ServiceBusProcessor>());
        client.CreateProcessor("topic-no-sub/Subscriptions/", Arg.Any<ServiceBusProcessorOptions>()).Returns(_ => Substitute.For<ServiceBusProcessor>());

        var sentScheduledTimes = new List<DateTimeOffset>();
        await sender.SendMessageAsync(Arg.Do<ServiceBusMessage>(m => sentScheduledTimes.Add(m.ScheduledEnqueueTime)), Arg.Any<CancellationToken>());

        sender.CreateMessageBatchAsync(Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var store = new List<ServiceBusMessage>();
                return ValueTask.FromResult(ServiceBusModelFactory.ServiceBusMessageBatch(
                    4_096L,
                    store,
                    new CreateMessageBatchOptions(),
                    m => m.Body.ToMemory().Length <= 2_000 && store.Count < 2));
            });

        var transport = new AzureServiceBusMessageTransport(
            options: Options.Create(new AzureServiceBusTransportOptions { SubscriptionName = "sub-via-opts" }),
            client: client);

        // First message fits (1 KB), second message exceeds 2 KB even in a fresh batch -> hits lines 246-248!
        var secondOversized = await transport.PublishBatchRawAsync("orders-topic", [
            (new byte[500], TransportMessageMetadata.Create("orders.v1")),
            (new byte[3_000], TransportMessageMetadata.Create("orders.v1"))
        ]);
        secondOversized.IsFailure.Should().BeTrue();
        secondOversized.Error.Code.Should().Be("AzureServiceBus.MessageTooLarge");
        secondOversized.Error.Description.Should().Contain("orders-topic");

        var beforeDefer = DateTimeOffset.UtcNow;
        (await transport.DeferRawAsync("orders-topic", new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1"), TimeSpan.FromMinutes(-5))).IsSuccess.Should().BeTrue();
        (await transport.DeferRawAsync("orders-topic", new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1"), TimeSpan.FromMinutes(10))).IsSuccess.Should().BeTrue();
        sentScheduledTimes[0].Should().BeCloseTo(beforeDefer, TimeSpan.FromSeconds(5));
        sentScheduledTimes[1].Should().BeOnOrAfter(beforeDefer.AddMinutes(9));

        // SubscriptionName option (non-whitespace) creates topic/subscription processor, while whitespace SubscriptionName uses queue processor
        (await transport.SubscribeAsync("topic-via-opts", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions())).IsSuccess.Should().BeTrue();
        client.Received(1).CreateProcessor("topic-via-opts", "sub-via-opts", Arg.Any<ServiceBusProcessorOptions>());

        var wsSubTransport = new AzureServiceBusMessageTransport(
            options: Options.Create(new AzureServiceBusTransportOptions { SubscriptionName = "   " }),
            client: client);
        (await wsSubTransport.SubscribeAsync("/Subscriptions/no-topic", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions())).IsSuccess.Should().BeTrue();
        (await wsSubTransport.SubscribeAsync("topic-no-sub/Subscriptions/", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions())).IsSuccess.Should().BeTrue();

        // PartitionKey precedence: PartitionKey -> SessionId -> ApplicationProperties["partition-key"], plus schema-version=0 -> 1
        var processField = typeof(ServiceBusProcessor).GetField("_processMessageAsync", BindingFlags.NonPublic | BindingFlags.Instance | BindingFlags.FlattenHierarchy)!;
        var pkProcessor = Substitute.For<ServiceBusProcessor>();
        var receiver = Substitute.For<ServiceBusReceiver>();
        var metas = new List<TransportMessageMetadata>();

        var transportPk = new AzureServiceBusMessageTransport(client: client);
        client.CreateProcessor("q-pk", Arg.Any<ServiceBusProcessorOptions>()).Returns(pkProcessor);
        await transportPk.SubscribeAsync("q-pk", (_, m, _) => { metas.Add(m); return ValueTask.FromResult(TransportAckResult.Ack); }, new TransportSubscriptionOptions());
        var handler = (Func<ProcessMessageEventArgs, Task>)processField.GetValue(pkProcessor)!;

        var msgPkVsSession = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: new BinaryData("{}"),
            partitionKey: "pk-primary",
            sessionId: "session-secondary",
            properties: new Dictionary<string, object> { ["partition-key"] = "header-tertiary", ["schema-version"] = "0" });
        await handler(AzureServiceBusTestFactory.CreateProcessMessageEventArgs(msgPkVsSession, receiver, CancellationToken.None));
        metas[0].PartitionKey.Should().Be("pk-primary");
        metas[0].SchemaVersion.Should().Be(1);

        var msgSessionVsHeader = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: new BinaryData("{}"),
            partitionKey: null,
            sessionId: "session-secondary",
            properties: new Dictionary<string, object> { ["partition-key"] = "header-tertiary" });
        await handler(AzureServiceBusTestFactory.CreateProcessMessageEventArgs(msgSessionVsHeader, receiver, CancellationToken.None));
        metas[1].PartitionKey.Should().Be("session-secondary");

        var msgHeaderOnly = ServiceBusModelFactory.ServiceBusReceivedMessage(
            body: new BinaryData("{}"),
            partitionKey: null,
            sessionId: null,
            properties: new Dictionary<string, object> { ["partition-key"] = "header-tertiary" });
        await handler(AzureServiceBusTestFactory.CreateProcessMessageEventArgs(msgHeaderOnly, receiver, CancellationToken.None));
        metas[2].PartitionKey.Should().Be("header-tertiary");

        await transport.DisposeAsync();
        (await transport.CheckReadinessAsync()).Description.Should().Be("Azure Service Bus client is closed or disposed.");
    }
}
