// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Amazon.SQS;
using Amazon.SQS.Model;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.AwsSqs;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.AwsSqs.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialAwsSqsTests
{
    [Fact]
    public async Task PublishAndConsume_MoreThan10AttributesEmptyValuesAndSpoofedHeaders_PacksWithin10AttributesAndRoundTripsLosslessly()
    {
        // Covers ELM-ADV-079, ELM-ADV-083 & INV-19
        var client = Substitute.For<IAmazonSQS>();
        SendMessageRequest? capturedSend = null;
        client.SendMessageAsync(Arg.Do<SendMessageRequest>(r => capturedSend = r), Arg.Any<CancellationToken>())
            .Returns(new SendMessageResponse { MessageId = "sqs-1" });

        await using var transport = new AwsSqsMessageTransport(sqsClient: client);
        var customHeaders = new Dictionary<string, string>
        {
            ["x-h1"] = "v1",
            ["x-h2"] = "v2",
            ["x-h3"] = "v3",
            ["x-h4"] = "v4",
            ["x-h5"] = "v5",
            ["x-empty"] = string.Empty,
            ["tenant-id"] = "forged-tenant"
        };

        var meta = new TransportMessageMetadata(
            MessageId: "msg-sqs-10",
            MessageType: "orders.created.v2",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-10",
            CausationId: "cause-10",
            TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            TenantId: "real-tenant",
            PartitionKey: "pk-standard",
            ContentType: "application/json",
            SchemaVersion: 2,
            Headers: customHeaders);

        var pubResult = await transport.PublishRawAsync("https://sqs.us-east-1.amazonaws.com/123/standard-orders", Encoding.UTF8.GetBytes("{\"ok\":true}"), meta);

        pubResult.IsSuccess.Should().BeTrue();
        capturedSend.Should().NotBeNull();
        capturedSend!.MessageAttributes.Count.Should().BeLessThanOrEqualTo(10, "AWS SQS rejects > 10 MessageAttributes");
        capturedSend.MessageAttributes.Values.Should().AllSatisfy(v => v.StringValue.Should().NotBeNullOrEmpty("AWS SQS rejects empty StringValue"));
        capturedSend.MessageAttributes["tenant-id"].StringValue.Should().Be("real-tenant");
        // Standard (non-.fifo) queue MUST NOT set MessageGroupId or MessageDeduplicationId
        capturedSend.MessageGroupId.Should().BeNull();
        capturedSend.MessageDeduplicationId.Should().BeNull();

        // Now verify round-trip unpacking on SubscribeAsync
        using var cts = new CancellationTokenSource();
        var consumedTcs = new TaskCompletionSource<TransportMessageMetadata>(TaskCreationOptions.RunContinuationsAsynchronously);
        int call = 0;

        client.ReceiveMessageAsync(Arg.Any<ReceiveMessageRequest>(), Arg.Any<CancellationToken>())
            .Returns(async ci =>
            {
                if (Interlocked.Increment(ref call) == 1)
                {
                    return new ReceiveMessageResponse
                    {
                        Messages =
                        [
                            new Message
                            {
                                MessageId = "sqs-1",
                                ReceiptHandle = "rh-1",
                                Body = capturedSend.MessageBody,
                                MessageAttributes = capturedSend.MessageAttributes
                            }
                        ]
                    };
                }

                var ct = ci.Arg<CancellationToken>();
                var waitTcs = new TaskCompletionSource<ReceiveMessageResponse>();
                ct.Register(() => waitTcs.TrySetCanceled());
                return await waitTcs.Task;
            });

        await transport.SubscribeAsync(
            "https://sqs.us-east-1.amazonaws.com/123/standard-orders",
            (_, m, _) =>
            {
                consumedTcs.TrySetResult(m);
                return ValueTask.FromResult(TransportAckResult.NackRequeue);
            },
            new TransportSubscriptionOptions(),
            cts.Token);

        var unpackedMeta = await consumedTcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await Task.Delay(50);
        await cts.CancelAsync();

        unpackedMeta.TenantId.Should().Be("real-tenant");
        unpackedMeta.PartitionKey.Should().Be("pk-standard");
        unpackedMeta.Headers!["x-h1"].Should().Be("v1");
        unpackedMeta.Headers["x-h5"].Should().Be("v5");
        unpackedMeta.Headers["x-empty"].Should().BeEmpty();

        // ELM-ADV-082: NackRequeue must reset visibility timeout to 0 for immediate redelivery
        await client.Received(1).ChangeMessageVisibilityAsync(
            "https://sqs.us-east-1.amazonaws.com/123/standard-orders",
            "rh-1",
            0,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task PublishRawAsync_FifoWithoutPartitionKeyAndRawJson210KbPayload_Preserves256KbBudgetAndBatchChunksBy10()
    {
        // Covers ELM-ADV-080, ELM-ADV-081, ELM-ADV-089 & IBatchMessageTransport
        var client = Substitute.For<IAmazonSQS>();
        SendMessageRequest? capturedSend = null;
        client.SendMessageAsync(Arg.Do<SendMessageRequest>(r => capturedSend = r), Arg.Any<CancellationToken>())
            .Returns(new SendMessageResponse());

        var batchRequests = new List<SendMessageBatchRequest>();
        client.SendMessageBatchAsync(Arg.Do<SendMessageBatchRequest>(b => batchRequests.Add(b)), Arg.Any<CancellationToken>())
            .Returns(new SendMessageBatchResponse { Failed = [] });

        var transport = new AwsSqsMessageTransport(
            options: Options.Create(new AwsSqsTransportOptions { UseRawJsonPayload = true }),
            sqsClient: client);

        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Healthy);

        // 210 KB JSON payload (would inflate to 280 KB > 256 KB SQS limit under Base64, stays 210 KB under UseRawJsonPayload)
        var json210Kb = Encoding.UTF8.GetBytes("{\"data\":\"" + new string('A', 210_000) + "\"}");
        var fifoMetaWithoutPk = TransportMessageMetadata.Create("orders.fifo.v1");
        var singleRes = await transport.PublishRawAsync("https://sqs.us-east-1.amazonaws.com/123/orders.fifo", json210Kb, fifoMetaWithoutPk);

        singleRes.IsSuccess.Should().BeTrue();
        capturedSend.Should().NotBeNull();
        Encoding.UTF8.GetByteCount(capturedSend!.MessageBody).Should().BeLessThan(256 * 1024);
        capturedSend.MessageGroupId.Should().Be("default");
        capturedSend.MessageDeduplicationId.Should().Be(fifoMetaWithoutPk.MessageId);

        // Batch of 23 items -> chunked into 10 + 10 + 3 native SendMessageBatchAsync calls
        var batch = Enumerable.Range(0, 23)
            .Select(i => ((ReadOnlyMemory<byte>)Encoding.UTF8.GetBytes($"{{\"i\":{i}}}"), TransportMessageMetadata.Create("orders.fifo.v1")))
            .ToList();

        var batchRes = await transport.PublishBatchRawAsync("https://sqs.us-east-1.amazonaws.com/123/orders.fifo", batch);
        batchRes.IsSuccess.Should().BeTrue();
        batchRequests.Select(r => r.Entries.Count).Should().Equal(10, 10, 3);

        // Partial failure in SendMessageBatchResponse returns AwsSqs.BatchPublishPartialFailure and redacts secrets
        client.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>())
            .Returns(new SendMessageBatchResponse
            {
                Failed = [new BatchResultErrorEntry { Id = "0", Code = "SenderFault", Message = "Invalid entry SecretAccessKey=TopSecret123" }]
            });
        var partialFail = await transport.PublishBatchRawAsync("https://sqs.us-east-1.amazonaws.com/123/orders.fifo", batch.Take(2).ToList());
        partialFail.IsFailure.Should().BeTrue();
        partialFail.Error.Description.Should().NotContain("TopSecret123");

        // External plain-JSON non-Base64 consumer message with native SentTimestamp and MessageGroupId round-trips without FormatException
        using var plainCts = new CancellationTokenSource();
        var plainReceived = new TaskCompletionSource<(string Json, TransportMessageMetadata Meta)>(TaskCreationOptions.RunContinuationsAsynchronously);
        int plainCall = 0;
        client.ReceiveMessageAsync(Arg.Any<ReceiveMessageRequest>(), Arg.Any<CancellationToken>())
            .Returns(async ci =>
            {
                if (Interlocked.Increment(ref plainCall) == 1)
                {
                    return new ReceiveMessageResponse
                    {
                        Messages =
                        [
                            new Message
                            {
                                MessageId = "ext-1",
                                ReceiptHandle = "rh-ext",
                                Body = "{\"external\":true}",
                                Attributes = new Dictionary<string, string>
                                {
                                    ["SentTimestamp"] = "1765584000000",
                                    ["MessageGroupId"] = "fifo-group-ext"
                                },
                                MessageAttributes = new Dictionary<string, MessageAttributeValue>()
                            }
                        ]
                    };
                }

                var ct = ci.Arg<CancellationToken>();
                var tcs = new TaskCompletionSource<ReceiveMessageResponse>();
                ct.Register(() => tcs.TrySetCanceled());
                return await tcs.Task;
            });

        await transport.SubscribeAsync(
            "https://sqs.us-east-1.amazonaws.com/123/orders.fifo",
            (bytes, m, _) =>
            {
                plainReceived.TrySetResult((Encoding.UTF8.GetString(bytes.Span), m));
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions(),
            plainCts.Token);

        var (plainJson, plainMeta) = await plainReceived.Task.WaitAsync(TimeSpan.FromSeconds(2));
        await plainCts.CancelAsync();
        plainJson.Should().Be("{\"external\":true}");
        plainMeta.PartitionKey.Should().Be("fifo-group-ext");
        plainMeta.Timestamp.ToUnixTimeMilliseconds().Should().Be(1765584000000L);

        await transport.DisposeAsync();
        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Unhealthy);
    }

    [Fact]
    public async Task AwsSqsTransport_ReadinessDecodeBatchGuardsAndDiRegistration_SatisfyContractInvariants()
    {
        // 1) DI registration forwards IMessageTransport, IBatchMessageTransport, and ITransportReadinessCheck, and removes prior IBatchMessageTransport, IDeferableMessageTransport, ITransportReadinessCheck, AwsSqsMessageTransport
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddSingleton(Substitute.For<IBatchMessageTransport>());
        services.AddSingleton(Substitute.For<IDeferableMessageTransport>());
        services.AddSingleton(Substitute.For<ITransportReadinessCheck>());
        services.AddSingleton(new AwsSqsMessageTransport(sqsClient: Substitute.For<IAmazonSQS>()));
        services.AddAwsSqsMessagingTransport(o =>
        {
            o.ServiceUrl = "http://localhost:4566";
            o.Region = "us-east-1";
        });
        services.Count(d => d.ServiceType == typeof(IBatchMessageTransport)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(ITransportReadinessCheck)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(AwsSqsMessageTransport)).Should().Be(1);
        await using (var sp = services.BuildServiceProvider())
        {
            sp.GetService<IDeferableMessageTransport>().Should().BeNull();
            var sqs = sp.GetRequiredService<AwsSqsMessageTransport>();
            sp.GetRequiredService<IMessageTransport>().Should().BeSameAs(sqs);
            sp.GetRequiredService<IBatchMessageTransport>().Should().BeSameAs(sqs);
            sp.GetRequiredService<ITransportReadinessCheck>().Should().BeSameAs(sqs);
        }

        // 2) CheckReadinessAsync: missing ServiceUrl & Region -> Unhealthy; ServiceUrl only -> Healthy; Region only -> Healthy; cancelled token -> throws; disposed -> exact message
        var client = Substitute.For<IAmazonSQS>();
        await using (var unconfigured = new AwsSqsMessageTransport(Options.Create(new AwsSqsTransportOptions { Region = "  ", ServiceUrl = "  " }), client))
        {
            var r = await unconfigured.CheckReadinessAsync();
            r.Status.Should().Be(HealthStatus.Unhealthy);
            r.Description.Should().Be("AWS SQS message transport lacks a configured region or service URL.");

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await ((Func<Task>)(async () => await unconfigured.CheckReadinessAsync(cts.Token))).Should().ThrowAsync<OperationCanceledException>();
        }

        await using (var serviceUrlOnly = new AwsSqsMessageTransport(Options.Create(new AwsSqsTransportOptions { Region = "", ServiceUrl = "http://localhost:4566" }), client))
        {
            var r = await serviceUrlOnly.CheckReadinessAsync();
            r.Status.Should().Be(HealthStatus.Healthy);
            r.Description.Should().Be("AWS SQS client is active and ready.");
        }

        // 3) PublishBatchRawAsync guards, empty batch, Standard vs FIFO entry construction (with and without PartitionKey/MessageId), chunk #2 partial failure count, exception vs cancellation
        var batchClient = Substitute.For<IAmazonSQS>();
        var batchTransport = new AwsSqsMessageTransport(Options.Create(new AwsSqsTransportOptions { Region = "us-east-1" }), batchClient);

        await ((Func<Task>)(async () => await batchTransport.PublishBatchRawAsync("  ", []))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await batchTransport.PublishBatchRawAsync("https://sqs/q", null!))).Should().ThrowAsync<ArgumentNullException>();
        (await batchTransport.PublishBatchRawAsync("https://sqs/q", [])).IsSuccess.Should().BeTrue();
        await batchClient.DidNotReceive().SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>());

        // Exact 10-item batch executes exactly 1 SendMessageBatchAsync call (kills offset <= batch.Count)
        batchClient.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>())
            .Returns(new SendMessageBatchResponse { Failed = [] });
        var exact10Batch = Enumerable.Range(0, 10)
            .Select(i => ((ReadOnlyMemory<byte>)new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1")))
            .ToList();
        (await batchTransport.PublishBatchRawAsync("https://sqs/q", exact10Batch)).IsSuccess.Should().BeTrue();
        await batchClient.Received(1).SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>());
        batchClient.ClearReceivedCalls();

        // Attribute boundary tests:
        // (a) single empty-valued custom header with <=10 total attributes MUST still pack into _elm_headers
        // (b) exact 10 attributes (4 base + 6 non-empty custom = 10) stays direct without _elm_headers
        // (c) 11 attributes (5 base + 6 non-empty custom = 11, where 5 - 6 = -1 <= 10!) MUST pack into _elm_headers
        SendMessageRequest? singleCap = null;
        batchClient.SendMessageAsync(Arg.Do<SendMessageRequest>(r => singleCap = r), Arg.Any<CancellationToken>())
            .Returns(new SendMessageResponse { MessageId = "s1" });

        var emptyOneHdrMeta = new TransportMessageMetadata("id1", "orders.v1", DateTimeOffset.UtcNow, "c1", Headers: new Dictionary<string, string> { ["x-empty-only"] = "" });
        (await batchTransport.PublishRawAsync("https://sqs/q", new byte[] { 1 }, emptyOneHdrMeta)).IsSuccess.Should().BeTrue();
        singleCap!.MessageAttributes.Should().ContainKey("_elm_headers").And.NotContainKey("x-empty-only");

        var sixCustom = Enumerable.Range(1, 6).ToDictionary(k => $"x-h{k}", k => $"v{k}");
        var exact10Meta = new TransportMessageMetadata("id2", "orders.v1", DateTimeOffset.UtcNow, "c2", Headers: sixCustom); // 4 base + 6 custom == 10!
        (await batchTransport.PublishRawAsync("https://sqs/q", new byte[] { 1 }, exact10Meta)).IsSuccess.Should().BeTrue();
        singleCap.MessageAttributes.Count.Should().Be(10);
        singleCap.MessageAttributes.Should().NotContainKey("_elm_headers");

        var elevenMeta = new TransportMessageMetadata("id3", "orders.v1", DateTimeOffset.UtcNow, "c3", TenantId: "t1", Headers: sixCustom); // 5 base + 6 custom == 11!
        (await batchTransport.PublishRawAsync("https://sqs/q", new byte[] { 1 }, elevenMeta)).IsSuccess.Should().BeTrue();
        singleCap.MessageAttributes.Should().ContainKey("_elm_headers");

        // Direct non-overflow headers fitting within 10 slots (and "_elm_headers" spoofed key stripped!) + Base64 encoding (exact padding vs non-padded lengths)
        var sentBatches = new List<SendMessageBatchRequest>();
        int batchCall = 0;
        batchClient.SendMessageBatchAsync(Arg.Do<SendMessageBatchRequest>(r => sentBatches.Add(r)), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                if (Interlocked.Increment(ref batchCall) == 2)
                {
                    // Chunk 2 (2 items) has 1 failure -> total published must be 10 + 1 = 11!
                    return new SendMessageBatchResponse
                    {
                        Failed = [new BatchResultErrorEntry { Id = "m11", Code = "InternalError", Message = "Fail in chunk 2" }]
                    };
                }
                return new SendMessageBatchResponse { Failed = [] };
            });

        var items12Fifo = Enumerable.Range(0, 12).Select(i =>
        {
            var hdrs = new Dictionary<string, string>
            {
                ["x-direct"] = "ok",
                ["_elm_headers"] = "{\"injected\":\"blocked\"}"
            };
            var pk = i % 2 == 0 ? "explicit-group" : "   ";
            var mid = i % 3 == 0 ? string.Empty : $"id-{i}";
            var m = new TransportMessageMetadata(mid, "orders.v1", DateTimeOffset.UtcNow, "corr", PartitionKey: pk, Headers: hdrs);
            return ((ReadOnlyMemory<byte>)new byte[] { 1, 2, 3, 4 }, m);
        }).ToList();

        var chunk2Fail = await batchTransport.PublishBatchRawAsync("https://sqs/orders.fifo", items12Fifo);
        chunk2Fail.IsFailure.Should().BeTrue();
        chunk2Fail.Error.Code.Should().Be("AwsSqs.BatchPublishPartialFailure");
        chunk2Fail.Error.Description.Should().Contain("Published 11 of 12 messages");
        sentBatches[0].Entries[0].Id.Should().Be("m0");
        sentBatches[0].Entries[1].Id.Should().Be("m1");
        sentBatches[0].Entries[0].MessageGroupId.Should().Be("explicit-group");
        sentBatches[0].Entries[1].MessageGroupId.Should().Be("default");
        sentBatches[0].Entries[0].MessageDeduplicationId.Should().HaveLength(32);
        sentBatches[0].Entries[1].MessageDeduplicationId.Should().Be("id-1");
        sentBatches[0].Entries[0].MessageAttributes.Should().ContainKey("x-direct");
        sentBatches[0].Entries[0].MessageAttributes.Should().NotContainKey("_elm_headers");

        // Standard queue batch does NOT populate MessageGroupId or MessageDeduplicationId
        sentBatches.Clear();
        batchClient.SendMessageBatchAsync(Arg.Do<SendMessageBatchRequest>(r => sentBatches.Add(r)), Arg.Any<CancellationToken>())
            .Returns(new SendMessageBatchResponse { Failed = [] });
        var stdBatchRes = await batchTransport.PublishBatchRawAsync("https://sqs/orders-standard", items12Fifo.Take(2).ToList());
        stdBatchRes.IsSuccess.Should().BeTrue();
        sentBatches[0].Entries[0].MessageGroupId.Should().BeNull();
        sentBatches[0].Entries[0].MessageDeduplicationId.Should().BeNull();

        // Batch exception redaction vs OperationCanceledException propagation
        batchClient.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>())
            .Returns<Task<SendMessageBatchResponse>>(_ => throw new InvalidOperationException("SecretAccessKey=Leak999"));
        var batchExRes = await batchTransport.PublishBatchRawAsync("https://sqs/orders-standard", items12Fifo.Take(1).ToList());
        batchExRes.IsFailure.Should().BeTrue();
        batchExRes.Error.Code.Should().Be("AwsSqs.BatchPublishFailed");
        batchExRes.Error.Description.Should().NotContain("Leak999");

        batchClient.SendMessageBatchAsync(Arg.Any<SendMessageBatchRequest>(), Arg.Any<CancellationToken>())
            .Returns<Task<SendMessageBatchResponse>>(_ => throw new OperationCanceledException());
        await ((Func<Task>)(async () => await batchTransport.PublishBatchRawAsync("https://sqs/orders-standard", items12Fifo.Take(1).ToList()))).Should().ThrowAsync<OperationCanceledException>();

        // 4) DecodePayload branches: empty body, JSON array "[1,2]", 3-byte exact Base64 ("AQID") vs 1-byte padded Base64 ("AQ=="), non-Base64 plain text, schema-version=0 & SentTimestamp=0
        using var decodeCts = new CancellationTokenSource();
        var decodedPayloads = new List<(byte[] Bytes, TransportMessageMetadata Meta)>();
        var allDecoded = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int rxCall = 0;
        batchClient.ReceiveMessageAsync(Arg.Any<ReceiveMessageRequest>(), Arg.Any<CancellationToken>())
            .Returns(async ci =>
            {
                if (Interlocked.Increment(ref rxCall) == 1)
                {
                    return new ReceiveMessageResponse
                    {
                        Messages =
                        [
                            new Message { MessageId = "d1", ReceiptHandle = "r1", Body = "" },
                            new Message { MessageId = "d2", ReceiptHandle = "r2", Body = "  [1,2]" },
                            new Message { MessageId = "d3", ReceiptHandle = "r3", Body = Convert.ToBase64String(new byte[] { 10, 20, 30 }) },
                            new Message { MessageId = "d4", ReceiptHandle = "r4", Body = Convert.ToBase64String(new byte[] { 99 }) },
                            new Message
                            {
                                MessageId = "d5",
                                ReceiptHandle = "r5",
                                Body = "plain-non-base64!",
                                Attributes = new Dictionary<string, string> { ["SentTimestamp"] = "0", ["MessageGroupId"] = "sys-grp" },
                                MessageAttributes = new Dictionary<string, MessageAttributeValue>
                                {
                                    ["partition-key"] = new MessageAttributeValue { DataType = "String", StringValue = "attr-pk" },
                                    ["schema-version"] = new MessageAttributeValue { DataType = "String", StringValue = "0" },
                                    ["_elm_headers"] = new MessageAttributeValue { DataType = "String", StringValue = "   " }
                                }
                            }
                        ]
                    };
                }
                var ct = ci.Arg<CancellationToken>();
                var tcs = new TaskCompletionSource<ReceiveMessageResponse>();
                ct.Register(() => tcs.TrySetCanceled());
                return await tcs.Task;
            });

        await batchTransport.SubscribeAsync(
            "https://sqs/decode",
            (b, m, _) =>
            {
                lock (decodedPayloads)
                {
                    decodedPayloads.Add((b.ToArray(), m));
                    if (decodedPayloads.Count == 5) allDecoded.TrySetResult(true);
                }
                return ValueTask.FromResult(TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1 },
            decodeCts.Token);

        await allDecoded.Task.WaitAsync(TimeSpan.FromSeconds(3));
        await decodeCts.CancelAsync();

        decodedPayloads.Single(x => x.Meta.MessageId == "d1").Bytes.Should().BeEmpty();
        Encoding.UTF8.GetString(decodedPayloads.Single(x => x.Meta.MessageId == "d2").Bytes).Should().Be("  [1,2]");
        decodedPayloads.Single(x => x.Meta.MessageId == "d3").Bytes.Should().Equal(10, 20, 30);
        decodedPayloads.Single(x => x.Meta.MessageId == "d4").Bytes.Should().Equal(99);
        var d5 = decodedPayloads.Single(x => x.Meta.MessageId == "d5");
        Encoding.UTF8.GetString(d5.Bytes).Should().Be("plain-non-base64!");
        d5.Meta.PartitionKey.Should().Be("attr-pk"); // partition-key header takes precedence over systemGroupId fallback
        d5.Meta.SchemaVersion.Should().Be(1);

        await batchTransport.DisposeAsync();
        (await batchTransport.CheckReadinessAsync()).Description.Should().Be("AWS SQS message transport has been disposed.");
        await ((Func<Task>)(async () => await batchTransport.PublishBatchRawAsync("https://sqs/q", []))).Should().ThrowAsync<ObjectDisposedException>();
    }
}
