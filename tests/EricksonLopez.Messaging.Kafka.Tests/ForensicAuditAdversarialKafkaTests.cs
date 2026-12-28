// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using Confluent.Kafka;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Kafka.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialKafkaTests
{
    [Fact]
    public async Task SubscribeAsync_MaxConcurrency4BurstFollowedBySilentTopic_CommitsImmediatelyWithoutConsumerSyncLockDeadlock()
    {
        // Covers ELM-ADV-068 (P0 Deadlock Refutation):
        // Previously, the poll thread held `lock (consumerSyncLock)` inside blocking `consumer.Consume(cts.Token)` indefinitely
        // when the topic went silent, freezing all background worker tasks attempting `lock (consumerSyncLock) { consumer.Commit(...); }`.
        var consumer = Substitute.For<IConsumer<string, byte[]>>();
        using var cts = new CancellationTokenSource();

        var burst = Enumerable.Range(0, 4)
            .Select(i => new ConsumeResult<string, byte[]>
            {
                Topic = "payments",
                Partition = 0,
                Offset = i,
                Message = new Message<string, byte[]>
                {
                    Key = $"k-{i}",
                    Value = Encoding.UTF8.GetBytes($"{{\"seq\":{i}}}")
                }
            })
            .ToArray();

        int pollIndex = 0;
        var silentPollEntered = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        consumer.Consume(Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                int idx = Interlocked.Increment(ref pollIndex);
                if (idx <= 4)
                {
                    return burst[idx - 1];
                }

                silentPollEntered.TrySetResult(true);

                // Topic goes completely silent: block until the supplied CancellationToken fires!
                var token = callInfo.Arg<CancellationToken>();
                token.WaitHandle.WaitOne();
                token.ThrowIfCancellationRequested();
                return null!;
            });

        var finalOffsetCommitted = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        consumer.When(c => c.Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>()))
            .Do(callInfo =>
            {
                var offsets = callInfo.Arg<IEnumerable<TopicPartitionOffset>>();
                var max = offsets.Max(o => o.Offset.Value);
                if (max >= 4)
                {
                    finalOffsetCommitted.TrySetResult(max);
                }
            });

        await using var transport = new KafkaMessageTransport(
            options: Options.Create(new KafkaTransportOptions { EnableAutoCommit = false }),
            consumerFactory: _ => consumer);

        await transport.SubscribeAsync(
            "payments",
            async (_, _, ct) =>
            {
                await silentPollEntered.Task.WaitAsync(TimeSpan.FromSeconds(5), ct);
                await Task.Delay(50, ct);
                return TransportAckResult.Ack;
            },
            new TransportSubscriptionOptions { MaxConcurrency = 4 },
            cts.Token);

        await silentPollEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        var sw = Stopwatch.StartNew();
        var winner = await Task.WhenAny(finalOffsetCommitted.Task, Task.Delay(4000));
        sw.Stop();
        await cts.CancelAsync();

        winner.Should().BeSameAs(finalOffsetCommitted.Task, "worker Commit must wake or preempt silent poll loop without deadlocking on consumerSyncLock");
        (await finalOffsetCommitted.Task).Should().Be(4);
        sw.ElapsedMilliseconds.Should().BeLessThan(3500);
    }

    [Fact]
    public async Task SubscribeAsync_StrictAtLeastOnceDefault_NeverForceBridgesFailedOffset0EvenAfterMaxPendingExceeded()
    {
        // Covers ELM-ADV-070 & INV-05
        var consumer = Substitute.For<IConsumer<string, byte[]>>();
        using var cts = new CancellationTokenSource();

        var messages = Enumerable.Range(0, 15)
            .Select(i => new ConsumeResult<string, byte[]>
            {
                Topic = "orders",
                Partition = 0,
                Offset = i,
                Message = new Message<string, byte[]> { Key = $"k-{i}", Value = [(byte)i] }
            })
            .ToArray();

        int idx = 0;
        var allProcessed = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        int processedCount = 0;

        consumer.Consume(Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                int cur = Interlocked.Increment(ref idx);
                if (cur <= messages.Length)
                {
                    return messages[cur - 1];
                }

                var ct = callInfo.Arg<CancellationToken>();
                ct.WaitHandle.WaitOne();
                ct.ThrowIfCancellationRequested();
                return null!;
            });

        await using var transport = new KafkaMessageTransport(
            options: Options.Create(new KafkaTransportOptions
            {
                EnableAutoCommit = false,
                MaxPendingOffsetsPerPartition = 5, // Small limit; AllowOffsetGapBridgingOnOverflow defaults to FALSE
            }),
            consumerFactory: _ => consumer);

        await transport.SubscribeAsync(
            "orders",
            (payload, _, _) =>
            {
                int current = Interlocked.Increment(ref processedCount);
                if (current == messages.Length)
                {
                    allProcessed.TrySetResult(true);
                }

                // Deterministically fail offset 0 (payload byte 0); all subsequent 14 offsets (1..14) succeed
                return ValueTask.FromResult(payload.Span[0] == 0 ? TransportAckResult.NackRequeue : TransportAckResult.Ack);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 2 },
            cts.Token);

        await Task.WhenAny(allProcessed.Task, Task.Delay(2000));
        await Task.Delay(100);
        await cts.CancelAsync();

        consumer.DidNotReceive().Commit(Arg.Any<IEnumerable<TopicPartitionOffset>>());
    }

    [Fact]
    public async Task SubscribeAsync_SequentialVsConcurrentSettlementAndRebalanceRevocation_BehavesConsistently()
    {
        // Covers ELM-ADV-071 & ELM-ADV-072 & INV-06
        var consumer = Substitute.For<IConsumer<string, byte[]>>();
        using var cts = new CancellationTokenSource();

        var nackMsg = new ConsumeResult<string, byte[]>
        {
            Topic = "seq-topic",
            Partition = 0,
            Offset = 10,
            Message = new Message<string, byte[]> { Key = "k1", Value = [1] }
        };
        var dlqMsg = new ConsumeResult<string, byte[]>
        {
            Topic = "seq-topic",
            Partition = 0,
            Offset = 11,
            Message = new Message<string, byte[]> { Key = "k2", Value = [2] }
        };

        int seqCall = 0;
        var done = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        consumer.Consume(Arg.Any<CancellationToken>())
            .Returns(callInfo =>
            {
                int c = Interlocked.Increment(ref seqCall);
                if (c == 1) return nackMsg;
                if (c == 2) return dlqMsg;
                var ct = callInfo.Arg<CancellationToken>();
                ct.WaitHandle.WaitOne();
                ct.ThrowIfCancellationRequested();
                return null!;
            });

        await using var transport = new KafkaMessageTransport(
            options: Options.Create(new KafkaTransportOptions { EnableAutoCommit = false }),
            consumerFactory: _ => consumer);

        int handled = 0;
        await transport.SubscribeAsync(
            "seq-topic",
            (_, _, _) =>
            {
                int h = Interlocked.Increment(ref handled);
                if (h == 1) return ValueTask.FromResult(TransportAckResult.NackRequeue);
                done.TrySetResult(true);
                return ValueTask.FromResult(TransportAckResult.DeadLetter);
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1 },
            cts.Token);

        await Task.WhenAny(done.Task, Task.Delay(2000));
        await Task.Delay(50);
        await cts.CancelAsync();

        // NackRequeue in MaxConcurrency=1 seeks back to offset 10; DeadLetter commits offset 11
        consumer.Received(1).Seek(nackMsg.TopicPartitionOffset);
        consumer.Received(1).Commit(dlqMsg);

        // Verify partition revocation purges stale PartitionOffsetTracker state (INV-06)
        var tp = new TopicPartition("rebalance-topic", 2);
        transport.PartitionTrackers[tp] = new PartitionOffsetTracker();
        transport.HandlePartitionsRevoked([new TopicPartitionOffset(tp, 50)]);
        transport.PartitionTrackers.ContainsKey(tp).Should().BeFalse();
    }

    [Fact]
    public async Task PublishRawAsync_PossiblyPersistedRejectionReservedHeaderProtectionAndDisposeFlush_Enforced()
    {
        // Covers ELM-ADV-073, ELM-ADV-083, ELM-ADV-089
        var producer = Substitute.For<IProducer<string, byte[]>>();
        Message<string, byte[]>? capturedMsg = null;
        producer.ProduceAsync(Arg.Any<string>(), Arg.Do<Message<string, byte[]>>(m => capturedMsg = m), Arg.Any<CancellationToken>())
            .Returns(new DeliveryResult<string, byte[]> { Status = PersistenceStatus.PossiblyPersisted });

        var transport = new KafkaMessageTransport(
            options: Options.Create(new KafkaTransportOptions { RejectPossiblyPersisted = true }),
            producer: producer);

        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Healthy);

        var rawMeta = new TransportMessageMetadata(
            MessageId: "k-id-1",
            MessageType: "orders.v1",
            Timestamp: new DateTimeOffset(2026, 10, 1, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: "corr-1",
            TenantId: "real-tenant",
            Headers: new Dictionary<string, string> { ["tenant-id"] = "spoofed-tenant", ["x-custom"] = "ok" });

        var res = await transport.PublishRawAsync("orders", new byte[] { 1 }, rawMeta);
        res.IsFailure.Should().BeTrue();
        res.Error.Code.Should().Be("Kafka.PublishFailed");

        capturedMsg.Should().NotBeNull();
        capturedMsg!.Headers.TryGetLastBytes("tenant-id", out var tenantBytes).Should().BeTrue();
        Encoding.UTF8.GetString(tenantBytes!).Should().Be("real-tenant");

        await transport.DisposeAsync();
        producer.Received(1).Flush(Arg.Any<TimeSpan>());
        producer.Received(1).Dispose();
        (await transport.CheckReadinessAsync()).Status.Should().Be(HealthStatus.Unhealthy);
    }

    [Fact]
    public async Task KafkaTransport_SecurityConfigReadinessDiAndOffsetGapBridging_SatisfyContractInvariants()
    {
        // 1) ApplySecurityConfig with populated vs whitespace SASL/SSL settings + HandlePartitionsRevoked(null)
        var clientCfg = new ClientConfig();
        KafkaMessageTransport.ApplySecurityConfig(clientCfg, new KafkaTransportOptions
        {
            SecurityProtocol = SecurityProtocol.SaslSsl,
            SaslMechanism = SaslMechanism.ScramSha256,
            SaslUsername = "kafka-user",
            SaslPassword = "kafka-secret",
            SslCaLocation = "/etc/ssl/ca.pem"
        });
        clientCfg.SecurityProtocol.Should().Be(SecurityProtocol.SaslSsl);
        clientCfg.SaslMechanism.Should().Be(SaslMechanism.ScramSha256);
        clientCfg.SaslUsername.Should().Be("kafka-user");
        clientCfg.SaslPassword.Should().Be("kafka-secret");
        clientCfg.SslCaLocation.Should().Be("/etc/ssl/ca.pem");

        var blankCfg = new ClientConfig();
        KafkaMessageTransport.ApplySecurityConfig(blankCfg, new KafkaTransportOptions
        {
            SaslUsername = "   ",
            SaslPassword = "",
            SslCaLocation = "  "
        });
        blankCfg.SaslUsername.Should().BeNull();
        blankCfg.SaslPassword.Should().BeNull();
        blankCfg.SslCaLocation.Should().BeNull();

        // 2) DI extension removes IBatchMessageTransport, IDeferableMessageTransport, ITransportReadinessCheck & KafkaMessageTransport and forwards ITransportReadinessCheck
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddSingleton(Substitute.For<IBatchMessageTransport>());
        services.AddSingleton(Substitute.For<IDeferableMessageTransport>());
        services.AddSingleton(Substitute.For<ITransportReadinessCheck>());
        services.AddSingleton(new KafkaMessageTransport(Options.Create(new KafkaTransportOptions { BootstrapServers = "old:9092" }), Substitute.For<IProducer<string, byte[]>>()));
        services.AddKafkaMessagingTransport(o => o.BootstrapServers = "localhost:9092");
        services.Count(d => d.ServiceType == typeof(ITransportReadinessCheck)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(KafkaMessageTransport)).Should().Be(1);
        await using (var sp = services.BuildServiceProvider())
        {
            sp.GetService<IBatchMessageTransport>().Should().BeNull();
            sp.GetService<IDeferableMessageTransport>().Should().BeNull();
            var kfk = sp.GetRequiredService<KafkaMessageTransport>();
            sp.GetRequiredService<IMessageTransport>().Should().BeSameAs(kfk);
            sp.GetRequiredService<ITransportReadinessCheck>().Should().BeSameAs(kfk);
        }

        // 3) CheckReadinessAsync states + PossiblyPersisted allowed when RejectPossiblyPersisted=false + Persisted allowed when RejectPossiblyPersisted=true
        var producer = Substitute.For<IProducer<string, byte[]>>();
        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<string, byte[]>>(), Arg.Any<CancellationToken>())
            .Returns(new DeliveryResult<string, byte[]> { Status = PersistenceStatus.PossiblyPersisted });

        await using (var blankBootstrap = new KafkaMessageTransport(Options.Create(new KafkaTransportOptions { BootstrapServers = "  " }), producer))
        {
            var r = await blankBootstrap.CheckReadinessAsync();
            r.Status.Should().Be(HealthStatus.Unhealthy);
            r.Description.Should().Be("Kafka message transport is not configured with valid bootstrap servers.");

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await ((Func<Task>)(async () => await blankBootstrap.CheckReadinessAsync(cts.Token))).Should().ThrowAsync<OperationCanceledException>();
        }

        var permissiveTransport = new KafkaMessageTransport(
            Options.Create(new KafkaTransportOptions { BootstrapServers = "localhost:9092", RejectPossiblyPersisted = false }),
            producer);
        permissiveTransport.HandlePartitionsRevoked(null!);

        var healthy = await permissiveTransport.CheckReadinessAsync();
        healthy.Status.Should().Be(HealthStatus.Healthy);
        healthy.Description.Should().Be("Kafka producer handle is active and ready.");

        (await permissiveTransport.PublishRawAsync("orders", new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1"))).IsSuccess.Should().BeTrue();

        producer.ProduceAsync(Arg.Any<string>(), Arg.Any<Message<string, byte[]>>(), Arg.Any<CancellationToken>())
            .Returns(new DeliveryResult<string, byte[]> { Status = PersistenceStatus.Persisted });
        await using (var strictPersisted = new KafkaMessageTransport(
            Options.Create(new KafkaTransportOptions { BootstrapServers = "localhost:9092", RejectPossiblyPersisted = true }),
            producer))
        {
            (await strictPersisted.PublishRawAsync("orders", new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1"))).IsSuccess.Should().BeTrue();
        }

        await permissiveTransport.DisposeAsync();
        (await permissiveTransport.CheckReadinessAsync()).Description.Should().Be("Kafka message transport has been disposed.");

        // 4) PartitionOffsetTracker exact boundary & gap-bridging arithmetic assertions
        var bridged = new List<(long Start, long End)>();
        var tracker = new PartitionOffsetTracker(maxPendingOffsets: 2, allowGapBridgingOnOverflow: true, onGapBridged: (s, e) => bridged.Add((s, e)));
        tracker.BridgedGapCount.Should().Be(0);

        for (long o = 0; o <= 6; o++) tracker.Track(o);
        tracker.MarkCompleted(0).Should().Be(1);

        // Duplicate or older offset <= _highestCommittedOffset (0) must return null and never pollute PendingCommitCount
        tracker.MarkCompleted(0).Should().BeNull();
        tracker.MarkCompleted(-1).Should().BeNull();
        tracker.PendingCommitCount.Should().Be(0);

        // Offsets 1 & 2 fail (gap of 2: [1..2]); offsets 3 & 4 complete (reaching maxPendingOffsets == 2) -> bridges [1..2] and commits 5!
        tracker.MarkFailed(1);
        tracker.MarkFailed(2);
        tracker.MarkCompleted(3).Should().BeNull();
        tracker.MarkCompleted(4).Should().Be(5);
        tracker.BridgedGapCount.Should().Be(2);
        bridged.Should().ContainSingle().Which.Should().Be((1L, 2L));

        // Second gap: offset 5 fails (gap of 1: [5..5]); offsets 6 & 7 complete (contiguous pair after bridge!), and offset 9 completes with gap at 8!
        for (long o = 7; o <= 10; o++) tracker.Track(o);
        tracker.MarkFailed(5);
        tracker.MarkCompleted(6).Should().BeNull();
        tracker.MarkCompleted(7).Should().Be(8);
        tracker.BridgedGapCount.Should().Be(3);
        bridged.Should().Equal((1L, 2L), (5L, 5L));

        // Non-contiguous item after bridged min: offset 8 fails, offsets 9 and 11 complete -> bridges [8..8], advances over 9, stops at gap 10 (commits 10, NOT 12!)
        tracker.Track(11);
        tracker.MarkFailed(8);
        tracker.MarkFailed(10);
        tracker.MarkCompleted(9).Should().BeNull();
        tracker.MarkCompleted(11).Should().Be(10);
        tracker.PendingCommitCount.Should().Be(1);
    }
}
