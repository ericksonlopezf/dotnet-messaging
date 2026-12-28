// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.RabbitMQ;
using global::RabbitMQ.Client;
using global::RabbitMQ.Client.Events;
using global::RabbitMQ.Client.Exceptions;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Messaging.RabbitMQ.Tests;

[Trait("Category", "Adversarial")]
public sealed class ForensicAuditAdversarialRabbitMqTests
{
    [Fact]
    public async Task PublishRawAsync_64Threads500Messages_NeverAccessesSameChannelConcurrentlyAndDiscardsClosedChannels()
    {
        // Covers ELM-ADV-063 & INV-17
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(connection));

        var channelConcurrency = new System.Collections.Concurrent.ConcurrentDictionary<IChannel, int>();
        int maxPerChannelConcurrency = 0;
        var sync = new object();
        int channelCounter = 0;

        connection.CreateChannelAsync(Arg.Any<CreateChannelOptions>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                var idx = Interlocked.Increment(ref channelCounter);
                var ch = Substitute.For<IChannel>();
                int uses = 0;
                // Every 5th channel simulates closing after 3 publishes
                ch.IsOpen.Returns(_ => idx % 5 != 0 || Volatile.Read(ref uses) < 3);
                ch.When(c => c.BasicPublishAsync(
                    Arg.Any<string>(),
                    Arg.Any<string>(),
                    Arg.Any<bool>(),
                    Arg.Any<BasicProperties>(),
                    Arg.Any<ReadOnlyMemory<byte>>(),
                    Arg.Any<CancellationToken>()))
                    .Do(_ =>
                    {
                        Interlocked.Increment(ref uses);
                        var active = channelConcurrency.AddOrUpdate(ch, 1, (_, count) => count + 1);
                        lock (sync)
                        {
                            if (active > maxPerChannelConcurrency)
                            {
                                maxPerChannelConcurrency = active;
                            }
                        }
                        Thread.SpinWait(50);
                        channelConcurrency.AddOrUpdate(ch, 0, (_, count) => count - 1);
                    });
                return Task.FromResult(ch);
            });

        await using var transport = new RabbitMqMessageTransport(connectionFactory: factory);
        var payload = Encoding.UTF8.GetBytes("{\"id\":1}");

        await Parallel.ForEachAsync(
            Enumerable.Range(0, 500),
            new ParallelOptions { MaxDegreeOfParallelism = 64 },
            async (i, ct) =>
            {
                var meta = TransportMessageMetadata.Create("orders.v1", null, null, null, null, null, 1, null, $"rmq-{i}");
                var res = await transport.PublishRawAsync("orders.v1", payload, meta, ct);
                res.IsSuccess.Should().BeTrue();
            });

        maxPerChannelConcurrency.Should().Be(1, "no single RabbitMQ IChannel instance may be used concurrently by two threads");
    }

    [Fact]
    public async Task PublishRawAsync_ValidMessage_EmitsPersistentModeConfirmsAndBlocksHeaderTampering()
    {
        // Covers ELM-ADV-064, ELM-ADV-083 & INV-01
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        var channel = Substitute.For<IChannel>();
        channel.IsOpen.Returns(true);

        CreateChannelOptions? capturedChannelOpts = null;
        connection.CreateChannelAsync(Arg.Do<CreateChannelOptions>(o => capturedChannelOpts = o), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(channel));
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(connection));

        BasicProperties? capturedProps = null;
        await channel.BasicPublishAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Do<BasicProperties>(p => capturedProps = p),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>());

        await using var transport = new RabbitMqMessageTransport(connectionFactory: factory);
        var sentTimestamp = new DateTimeOffset(2026, 11, 15, 10, 30, 0, TimeSpan.Zero);
        var rawMeta = new TransportMessageMetadata(
            MessageId: "msg-rmq-dur",
            MessageType: "orders.created.v1",
            Timestamp: sentTimestamp,
            CorrelationId: "corr-1",
            TenantId: "tenant-real",
            Headers: new Dictionary<string, string>
            {
                ["tenant-id"] = "tenant-forged",
                ["schema-version"] = "999",
                ["x-app"] = "legit"
            });

        var result = await transport.PublishRawAsync("orders.queue", new byte[] { 1, 2 }, rawMeta);

        result.IsSuccess.Should().BeTrue();
        capturedChannelOpts.Should().NotBeNull();
        capturedChannelOpts!.PublisherConfirmationsEnabled.Should().BeTrue();
        capturedChannelOpts.PublisherConfirmationTrackingEnabled.Should().BeTrue();
        capturedProps.Should().NotBeNull();
        capturedProps!.DeliveryMode.Should().Be(DeliveryModes.Persistent);
        capturedProps.Timestamp.UnixTime.Should().Be(sentTimestamp.ToUnixTimeSeconds());
        capturedProps.Headers!["tenant-id"].Should().Be("tenant-real");
        capturedProps.Headers.ContainsKey("schema-version").Should().BeFalse();
        capturedProps.Headers["x-app"].Should().Be("legit");
    }

    [Fact]
    public async Task SubscribeAsync_PrefetchConcurrencyAndDispose_EnforceChannelLifecycle()
    {
        // Covers ELM-ADV-066 & ELM-ADV-067
        var factory = Substitute.For<IConnectionFactory>();
        var connection = Substitute.For<IConnection>();
        var consumerChannel = Substitute.For<IChannel>();
        CreateChannelOptions? capturedConsumerOpts = null;
        ushort capturedPrefetch = 0;
        IAsyncBasicConsumer? capturedConsumer = null;

        connection.CreateChannelAsync(Arg.Do<CreateChannelOptions>(o => capturedConsumerOpts = o), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(consumerChannel));
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(connection));

        await consumerChannel.BasicQosAsync(
            Arg.Any<uint>(),
            Arg.Do<ushort>(p => capturedPrefetch = p),
            Arg.Any<bool>(),
            Arg.Any<CancellationToken>());

        await consumerChannel.BasicConsumeAsync(
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Any<bool>(),
            Arg.Any<IDictionary<string, object?>>(),
            Arg.Do<IAsyncBasicConsumer>(c => capturedConsumer = c),
            Arg.Any<CancellationToken>());

        consumerChannel.BasicAckAsync(999UL, false, Arg.Any<CancellationToken>())
            .ThrowsAsync(new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "Connection reset")));

        var logger = new CapturingRabbitLogger();
        var transport = new RabbitMqMessageTransport(connectionFactory: factory, logger: logger);
        var subRes = await transport.SubscribeAsync(
            "orders.queue",
            (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack),
            new TransportSubscriptionOptions { MaxConcurrency = 16, PrefetchCount = 100_000 });

        subRes.IsSuccess.Should().BeTrue();
        capturedConsumerOpts.Should().NotBeNull();
        capturedConsumerOpts!.ConsumerDispatchConcurrency.Should().Be(16);
        capturedPrefetch.Should().Be(ushort.MaxValue);

        // Simulate channel closure mid-ack -> must not throw unhandled AlreadyClosedException and must log warning
        var act = async () => await capturedConsumer!.HandleBasicDeliverAsync(
            "ctag", 999UL, false, "ex", "rk", new BasicProperties(), ReadOnlyMemory<byte>.Empty, CancellationToken.None);
        await act.Should().NotThrowAsync();
        logger.Messages.Should().Contain(m => m.Contains("RabbitMQ consumer channel closed before acknowledging delivery tag 999", StringComparison.Ordinal));

        await transport.DisposeAsync();
        await consumerChannel.Received(1).CloseAsync();
        consumerChannel.Received(1).Dispose();
    }

    [Fact]
    public async Task PublishRawAsync_ErrorWithEmbeddedCredentials_RedactsSecretsAndReadinessReflectsDisposal()
    {
        // Covers ELM-ADV-084 & ELM-ADV-089
        var factory = Substitute.For<IConnectionFactory>();
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("Connect failed for amqp://admin:SuperSecretPass123@broker.local:5672/ with Password=MyPassword99;"));

        var transport = new RabbitMqMessageTransport(connectionFactory: factory);
        var unhealthy = await transport.CheckReadinessAsync();
        unhealthy.Status.Should().Be(HealthStatus.Unhealthy);
        unhealthy.Description.Should().StartWith("RabbitMQ readiness probe failed:");
        unhealthy.Description.Should().NotContain("SuperSecretPass123").And.NotContain("MyPassword99");

        var pubFailure = await transport.PublishRawAsync("orders", new byte[] { 1 }, TransportMessageMetadata.Create("orders.v1"));
        pubFailure.IsFailure.Should().BeTrue();
        pubFailure.Error.Description.Should().NotContain("SuperSecretPass123").And.NotContain("MyPassword99");

        await transport.DisposeAsync();
        var disposedHealth = await transport.CheckReadinessAsync();
        disposedHealth.Status.Should().Be(HealthStatus.Unhealthy);
        disposedHealth.Description.Should().Be("RabbitMQ message transport has been disposed.");
    }

    [Fact]
    public async Task RabbitMqTransport_OptionsSslReadinessTimestampAndDi_SatisfyContractInvariants()
    {
        // 1) RabbitMqTransportOptions defaults + SSL ConnectionFactory creation (empty vs explicit SslServerName + Uri)
        var defaultOpts = new RabbitMqTransportOptions();
        defaultOpts.PersistentDelivery.Should().BeTrue();
        defaultOpts.EnablePublisherConfirms.Should().BeTrue();
        defaultOpts.AutomaticRecoveryEnabled.Should().BeTrue();
        defaultOpts.TopologyRecoveryEnabled.Should().BeTrue();

        await using (var sslDefaultHostTransport = new RabbitMqMessageTransport(Options.Create(new RabbitMqTransportOptions
        {
            HostName = "mq-host.corp.local",
            Uri = new Uri("amqps://user:pass@mq-host.corp.local:5671/vhost1"),
            UseSsl = true,
            SslServerName = "   "
        })))
        {
            var cfField = typeof(RabbitMqMessageTransport).GetField("_connectionFactory", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var cf = (ConnectionFactory)cfField.GetValue(sslDefaultHostTransport)!;
            cf.Ssl.Enabled.Should().BeTrue();
            cf.Ssl.ServerName.Should().Be("mq-host.corp.local");
            cf.VirtualHost.Should().Be("vhost1");
        }

        await using (var sslExplicitSniTransport = new RabbitMqMessageTransport(Options.Create(new RabbitMqTransportOptions
        {
            HostName = "10.0.0.5",
            UseSsl = true,
            SslServerName = "sni.override.local"
        })))
        {
            var cfField = typeof(RabbitMqMessageTransport).GetField("_connectionFactory", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var cf = (ConnectionFactory)cfField.GetValue(sslExplicitSniTransport)!;
            cf.Ssl.Enabled.Should().BeTrue();
            cf.Ssl.ServerName.Should().Be("sni.override.local");
        }

        // 2) DI extension removes prior IBatchMessageTransport / IDeferableMessageTransport / ITransportReadinessCheck / RabbitMqMessageTransport and forwards ITransportReadinessCheck
        var services = new Microsoft.Extensions.DependencyInjection.ServiceCollection();
        services.AddSingleton(Substitute.For<IBatchMessageTransport>());
        services.AddSingleton(Substitute.For<IDeferableMessageTransport>());
        services.AddSingleton(Substitute.For<ITransportReadinessCheck>());
        services.AddSingleton(new RabbitMqMessageTransport(Options.Create(new RabbitMqTransportOptions { HostName = "stale.local" })));
        services.AddRabbitMqMessagingTransport(o => o.HostName = "rmq.di.local");
        services.Count(d => d.ServiceType == typeof(ITransportReadinessCheck)).Should().Be(1);
        services.Count(d => d.ServiceType == typeof(RabbitMqMessageTransport)).Should().Be(1);
        await using (var sp = services.BuildServiceProvider())
        {
            sp.GetService<IBatchMessageTransport>().Should().BeNull();
            sp.GetService<IDeferableMessageTransport>().Should().BeNull();
            var rmq = sp.GetRequiredService<RabbitMqMessageTransport>();
            var pubLockField = typeof(RabbitMqMessageTransport).GetField("_publishLock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
            var pubLock = (SemaphoreSlim)pubLockField.GetValue(rmq)!;
            pubLock.CurrentCount.Should().Be(Math.Max(1, Environment.ProcessorCount * 2));
            sp.GetRequiredService<IMessageTransport>().Should().BeSameAs(rmq);
            sp.GetRequiredService<ITransportReadinessCheck>().Should().BeSameAs(rmq);
        }

        // Synchronous Dispose cancels _shutdownCts before disposing
        var syncTransport = new RabbitMqMessageTransport(connectionFactory: Substitute.For<IConnectionFactory>());
        var ctsField = typeof(RabbitMqMessageTransport).GetField("_shutdownCts", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var shutdownCts = (CancellationTokenSource)ctsField.GetValue(syncTransport)!;
        bool syncCancelObserved = false;
        shutdownCts.Token.Register(() => syncCancelObserved = true);
        syncTransport.Dispose();
        syncCancelObserved.Should().BeTrue();

        // 3) CheckReadinessAsync open vs closed vs cancelled + connection recreation + transient/no-confirms/no-headers publish + timestamp roundtrip
        var factory = Substitute.For<IConnectionFactory>();
        var conn1 = Substitute.For<IConnection>();
        var conn2 = Substitute.For<IConnection>();
        var chClosedAfterUse = Substitute.For<IChannel>();
        var chOpen = Substitute.For<IChannel>();
        var consumerCh = Substitute.For<IChannel>();

        conn1.CloseReason.Returns((ShutdownEventArgs?)null);
        conn2.CloseReason.Returns((ShutdownEventArgs?)null);
        int connCreates = 0;
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref connCreates) == 1 ? conn1 : conn2));

        CreateChannelOptions? pubChanOpts = new CreateChannelOptions(true, true);
        int chCreates = 0;
        conn1.CreateChannelAsync(Arg.Do<CreateChannelOptions?>(o => pubChanOpts = o), Arg.Any<CancellationToken>())
            .Returns(_ => Task.FromResult(Interlocked.Increment(ref chCreates) == 1 ? chClosedAfterUse : chOpen));
        conn2.CreateChannelAsync(Arg.Do<CreateChannelOptions?>(o => pubChanOpts = o), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(consumerCh));

        chClosedAfterUse.IsOpen.Returns(false); // closed when returning to pool -> must be disposed, not pooled!
        chOpen.IsOpen.Returns(true);
        consumerCh.IsOpen.Returns(true);

        BasicProperties? minimalProps = null;
        await chClosedAfterUse.BasicPublishAsync(
            Arg.Any<string>(),
            Arg.Any<string>(),
            Arg.Any<bool>(),
            Arg.Do<BasicProperties>(p => minimalProps = p),
            Arg.Any<ReadOnlyMemory<byte>>(),
            Arg.Any<CancellationToken>());

        await using var transport = new RabbitMqMessageTransport(
            Options.Create(new RabbitMqTransportOptions { PersistentDelivery = false, EnablePublisherConfirms = false }),
            factory);

        var openHealth = await transport.CheckReadinessAsync();
        openHealth.Status.Should().Be(HealthStatus.Healthy);
        openHealth.Description.Should().Be("RabbitMQ connection is active and ready.");

        // Fast-path EnsureOpenConnectionAsync returns existing open connection without acquiring _initLock
        var initLockField = typeof(RabbitMqMessageTransport).GetField("_initLock", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance)!;
        var initLock = (SemaphoreSlim)initLockField.GetValue(transport)!;
        initLock.Wait(0).Should().BeTrue();
        try
        {
            var fastPathHealth = await transport.CheckReadinessAsync(new CancellationToken(canceled: true));
            fastPathHealth.Status.Should().Be(HealthStatus.Healthy);
        }
        finally
        {
            initLock.Release();
        }

        // Minimal metadata with no optional headers & SchemaVersion == 1 -> props.Headers remains null, DeliveryModes.Transient, channelOptions == null
        var minMeta = new TransportMessageMetadata("id-min", "orders.min", new DateTimeOffset(2026, 5, 1, 0, 0, 0, TimeSpan.Zero), "corr-min");
        (await transport.PublishRawAsync("q-min", new byte[] { 1 }, minMeta)).IsSuccess.Should().BeTrue();
        pubChanOpts.Should().BeNull();
        minimalProps!.DeliveryMode.Should().Be(DeliveryModes.Transient);
        minimalProps.Headers.Should().BeNull();
        chClosedAfterUse.Received(1).Dispose();

        // Simulate conn1 closing -> CheckReadinessAsync recreates conn2; if conn2 then has CloseReason != null -> Unhealthy "RabbitMQ connection is closed."
        conn1.CloseReason.Returns(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "closed"));
        conn2.CloseReason.Returns(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "immediately closed"));
        var closedHealth = await transport.CheckReadinessAsync();
        closedHealth.Status.Should().Be(HealthStatus.Unhealthy);
        closedHealth.Description.Should().Be("RabbitMQ connection is closed.");

        using var cancelledCts = new CancellationTokenSource();
        await cancelledCts.CancelAsync();
        conn2.CloseReason.Returns(new ShutdownEventArgs(ShutdownInitiator.Peer, 320, "closed"));
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>()).ThrowsAsync(new OperationCanceledException());
        await ((Func<Task>)(async () => await transport.CheckReadinessAsync(cancelledCts.Token))).Should().ThrowAsync<OperationCanceledException>();

        // Consumer timestamp (> 0 UnixTime vs 0 UnixTime) & schema-version <= 0 fallback
        conn2.CloseReason.Returns((ShutdownEventArgs?)null);
        factory.CreateConnectionAsync(Arg.Any<CancellationToken>()).Returns(Task.FromResult(conn2));
        IAsyncBasicConsumer? basicConsumer = null;
        CreateChannelOptions? subChanOpts = null;
        conn2.CreateChannelAsync(Arg.Do<CreateChannelOptions?>(o => subChanOpts = o), Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(consumerCh));
        await consumerCh.BasicConsumeAsync(Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<string>(), Arg.Any<bool>(), Arg.Any<bool>(), Arg.Any<IDictionary<string, object?>>(), Arg.Do<IAsyncBasicConsumer>(c => basicConsumer = c), Arg.Any<CancellationToken>());

        var observedMetas = new List<TransportMessageMetadata>();
        await transport.SubscribeAsync("q-ts", (_, m, _) =>
        {
            observedMetas.Add(m);
            return ValueTask.FromResult(TransportAckResult.Ack);
        }, new TransportSubscriptionOptions());

        subChanOpts!.PublisherConfirmationsEnabled.Should().BeFalse();
        subChanOpts.PublisherConfirmationTrackingEnabled.Should().BeFalse();

        var propsWithTs = new BasicProperties
        {
            Timestamp = new AmqpTimestamp(1_700_000_000L),
            Headers = new Dictionary<string, object?> { ["schema-version"] = Encoding.UTF8.GetBytes("0") }
        };
        await basicConsumer!.HandleBasicDeliverAsync("ct", 1UL, false, "", "q-ts", propsWithTs, ReadOnlyMemory<byte>.Empty, CancellationToken.None);
        observedMetas[0].Timestamp.Should().Be(DateTimeOffset.FromUnixTimeSeconds(1_700_000_000L));
        observedMetas[0].SchemaVersion.Should().Be(1);

        var propsZeroTs = new BasicProperties { Timestamp = new AmqpTimestamp(0L) };
        var beforeUtc = DateTimeOffset.UtcNow.AddSeconds(-5);
        await basicConsumer.HandleBasicDeliverAsync("ct", 2UL, false, "", "q-ts", propsZeroTs, ReadOnlyMemory<byte>.Empty, CancellationToken.None);
        observedMetas[1].Timestamp.Should().BeOnOrAfter(beforeUtc);
    }

    private sealed class CapturingRabbitLogger : ILogger<RabbitMqMessageTransport>
    {
        public List<string> Messages { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Messages.Add(formatter(state, exception));
    }
}
