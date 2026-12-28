// Copyright © Erickson Lopez. MIT License.
using System;
using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Linq;
using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Hosting;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.ObjectPool;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Adversarial;

using Error = EricksonLopez.Result.Error;
using ErrorType = EricksonLopez.Result.ErrorType;
using Result = EricksonLopez.Result.Result;

[Collection("NonParallelStressCollection")]
[Trait("Category", "ForensicAdversarial")]
public sealed partial class ForensicAuditAdversarialCoreTests
{
    [MessageType("forensic.order.v1")]
    public sealed record ForensicOrderV1(string OrderId, decimal Amount, DateTimeOffset CreatedAtUtc) : IMessage;

    [MessageType("forensic.order.v2")]
    public sealed record ForensicOrderV2(string OrderId, decimal Amount, DateTimeOffset CreatedAtUtc, string Currency = "USD", int Status = 1) : IMessage;

    [MessageType("forensic.order.v3")]
    public sealed record ForensicOrderV3(string OrderId, decimal Amount, DateTimeOffset CreatedAtUtc, string Currency, int Status, string Region) : IMessage;

    [MessageType("forensic.stock.struct.v1")]
    public readonly record struct ForensicStockStructV1([property: PartitionKey] Guid SkuId, int Delta) : IMessage;

    [MessageType("forensic.partitioned.order")]
    public sealed record ForensicPartitionedOrder([property: PartitionKey] Guid OrderId, string Tenant) : IMessage;

    [MessageType("forensic.email.noncritical")]
    public sealed record NonCriticalEmailMessage(string Recipient) : IMessage;

    [MessageType("forensic.payment.critical")]
    public sealed record CriticalPaymentMessage(string PaymentId, decimal Total) : IMessage;

    [JsonSerializable(typeof(ForensicOrderV1))]
    [JsonSerializable(typeof(ForensicOrderV2))]
    [JsonSerializable(typeof(ForensicOrderV3))]
    [JsonSerializable(typeof(ForensicStockStructV1))]
    internal sealed partial class ForensicModuleAJsonContext : JsonSerializerContext;

    [JsonSerializable(typeof(ForensicPartitionedOrder))]
    [JsonSerializable(typeof(NonCriticalEmailMessage))]
    [JsonSerializable(typeof(CriticalPaymentMessage))]
    internal sealed partial class ForensicModuleBJsonContext : JsonSerializerContext;

    public sealed class OrderV1ToV2Upcaster : IMessageUpcaster<ForensicOrderV1, ForensicOrderV2>
    {
        public ForensicOrderV2 Upcast(ForensicOrderV1 oldMessage, TransportMessageMetadata metadata) =>
            new(oldMessage.OrderId, oldMessage.Amount, oldMessage.CreatedAtUtc, "USD", 1);
    }

    public sealed class OrderV2ToV3Upcaster : IMessageUpcaster<ForensicOrderV2, ForensicOrderV3>
    {
        public ForensicOrderV3 Upcast(ForensicOrderV2 oldMessage, TransportMessageMetadata metadata) =>
            new(oldMessage.OrderId, oldMessage.Amount, oldMessage.CreatedAtUtc, oldMessage.Currency, oldMessage.Status, "US-EAST");
    }

    public sealed class OrderV2ToV1CyclicUpcaster : IMessageUpcaster<ForensicOrderV2, ForensicOrderV1>
    {
        public ForensicOrderV1 Upcast(ForensicOrderV2 oldMessage, TransportMessageMetadata metadata) =>
            new(oldMessage.OrderId, oldMessage.Amount, oldMessage.CreatedAtUtc);
    }

    public sealed class RecordingOrderV3Handler : IMessageHandler<ForensicOrderV3>
    {
        private readonly ConcurrentQueue<ForensicOrderV3> _sink;
        public RecordingOrderV3Handler(ConcurrentQueue<ForensicOrderV3> sink) => _sink = sink;

        public ValueTask<Result> HandleAsync(ForensicOrderV3 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _sink.Enqueue(message);
            return ValueTask.FromResult(Result.Success());
        }
    }

    public sealed class FirstOrderV1Handler : IMessageHandler<ForensicOrderV1>
    {
        private readonly ConcurrentQueue<string> _log;
        public FirstOrderV1Handler(ConcurrentQueue<string> log) => _log = log;

        public ValueTask<Result> HandleAsync(ForensicOrderV1 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _log.Enqueue($"H1:{message.OrderId}");
            return ValueTask.FromResult(Result.Success());
        }
    }

    public sealed class SecondOrderV1Handler : IMessageHandler<ForensicOrderV1>
    {
        private readonly ConcurrentQueue<string> _log;
        public SecondOrderV1Handler(ConcurrentQueue<string> log) => _log = log;

        public ValueTask<Result> HandleAsync(ForensicOrderV1 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _log.Enqueue($"H2:{message.OrderId}");
            return ValueTask.FromResult(Result.Success());
        }
    }

    public sealed class FailingSecondOrderV1Handler : IMessageHandler<ForensicOrderV1>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV1 message, MessageContext context, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result.Failure(Error.Failure("Handler2.Failed", "Simulated second handler failure.")));
    }

    public sealed class StructStockHandler : IMessageHandler<ForensicStockStructV1>
    {
        private readonly ConcurrentBag<Guid> _processed;
        public StructStockHandler(ConcurrentBag<Guid> processed) => _processed = processed;

        public ValueTask<Result> HandleAsync(ForensicStockStructV1 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _processed.Add(message.SkuId);
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class ManualTimeProvider : TimeProvider
    {
        private long _utcTicks;
        private readonly List<ManualTimer> _timers = new();
        private readonly object _sync = new();

        public ManualTimeProvider(DateTimeOffset? initialUtc = null)
        {
            _utcTicks = (initialUtc ?? new DateTimeOffset(2026, 12, 13, 0, 0, 0, TimeSpan.Zero)).UtcTicks;
        }

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

        public override long GetTimestamp() => Interlocked.Read(ref _utcTicks);

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public void Advance(TimeSpan delta)
        {
            var newTicks = Interlocked.Add(ref _utcTicks, delta.Ticks);
            List<ManualTimer> due;
            lock (_sync)
            {
                due = _timers.Where(t => !t.Disposed && t.DueTicks <= newTicks).ToList();
            }

            foreach (var timer in due)
            {
                timer.Fire(newTicks);
            }
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var now = Interlocked.Read(ref _utcTicks);
            var dueTicks = dueTime == Timeout.InfiniteTimeSpan ? long.MaxValue : now + Math.Max(0, dueTime.Ticks);
            var periodTicks = period == Timeout.InfiniteTimeSpan ? -1L : period.Ticks;
            var timer = new ManualTimer(this, callback, state, dueTicks, periodTicks);
            lock (_sync)
            {
                _timers.Add(timer);
            }

            if (dueTime == TimeSpan.Zero)
            {
                timer.Fire(now);
            }

            return timer;
        }

        private void Remove(ManualTimer timer)
        {
            lock (_sync)
            {
                _timers.Remove(timer);
            }
        }

        private sealed class ManualTimer : ITimer
        {
            private readonly ManualTimeProvider _owner;
            private readonly TimerCallback _callback;
            private readonly object? _state;
            public long DueTicks;
            private long _periodTicks;
            public volatile bool Disposed;

            public ManualTimer(ManualTimeProvider owner, TimerCallback callback, object? state, long dueTicks, long periodTicks)
            {
                _owner = owner;
                _callback = callback;
                _state = state;
                DueTicks = dueTicks;
                _periodTicks = periodTicks;
            }

            public void Fire(long nowTicks)
            {
                if (Disposed) return;
                if (_periodTicks > 0)
                {
                    DueTicks = nowTicks + _periodTicks;
                }
                else
                {
                    DueTicks = long.MaxValue;
                }

                _callback(_state);
            }

            public bool Change(TimeSpan dueTime, TimeSpan period)
            {
                if (Disposed) return false;
                var now = _owner.GetUtcNow().UtcTicks;
                DueTicks = dueTime == Timeout.InfiniteTimeSpan ? long.MaxValue : now + Math.Max(0, dueTime.Ticks);
                _periodTicks = period == Timeout.InfiniteTimeSpan ? -1L : period.Ticks;
                return true;
            }

            public void Dispose()
            {
                Disposed = true;
                _owner.Remove(this);
            }

            public ValueTask DisposeAsync()
            {
                Dispose();
                return ValueTask.CompletedTask;
            }
        }
    }

    // ELM-ADV-001: TransportMessageMetadata factory validation and safe dispatch handling on positional constructor edge values
    [Fact]
    public async Task TransportMessageMetadata_WhenConstructedWithInvalidFactoryOrPositionalValues_EnforcesGuardsAndSafeDispatch()
    {
        Action emptyType = () => TransportMessageMetadata.Create("   ");
        emptyType.Should().Throw<ArgumentException>();

        Action zeroSchema = () => TransportMessageMetadata.Create("forensic.order.v1", schemaVersion: 0);
        zeroSchema.Should().Throw<ArgumentOutOfRangeException>();

        var positional = new TransportMessageMetadata(
            MessageId: string.Empty,
            MessageType: " ",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: string.Empty,
            SchemaVersion: 0);

        using var sp = new ServiceCollection().AddMessaging().BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        Func<Task> whitespaceDispatch = async () => await dispatcher.DispatchAsync(positional.MessageType, Encoding.UTF8.GetBytes("{}"), positional, sp);
        await whitespaceDispatch.Should().ThrowAsync<ArgumentException>();
    }

    // ELM-ADV-002: Concurrent MessageIdGenerator mutation and fallback resilience when custom generator returns empty
    [Fact]
    public void MessageIdGenerator_UnderConcurrentMutationAndEmptyReturn_NeverProducesNullEmptyOrDuplicateIds()
    {
        var original = TransportMessageMetadata.MessageIdGenerator;
        try
        {
            Action setNull = () => TransportMessageMetadata.MessageIdGenerator = null!;
            setNull.Should().Throw<ArgumentNullException>();

            var generatedIds = new ConcurrentBag<string>();
            Parallel.For(0, 200, i =>
            {
                if (i % 25 == 0)
                {
                    TransportMessageMetadata.MessageIdGenerator = static () => string.Empty;
                }
                else if (i % 25 == 12)
                {
                    TransportMessageMetadata.MessageIdGenerator = original;
                }

                var meta = TransportMessageMetadata.Create("forensic.order.v1");
                generatedIds.Add(meta.MessageId);
            });

            generatedIds.Should().HaveCount(200);
            generatedIds.All(id => !string.IsNullOrWhiteSpace(id) && id.Length == 32).Should().BeTrue();
            generatedIds.Distinct(StringComparer.Ordinal).Count().Should().Be(200);
        }
        finally
        {
            TransportMessageMetadata.MessageIdGenerator = original;
        }
    }

    // ELM-ADV-003: Post-publish dictionary mutation isolation
    [Fact]
    public async Task PublishAsync_WhenCallerMutatesHeadersDictionaryAfterPublish_ConsumerObservesImmutableSnapshot()
    {
        var observedHeader = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        using var sp = services.BuildServiceProvider();

        var transport = sp.GetRequiredService<IMessageTransport>();
        await transport.SubscribeAsync("forensic.order.v1", (payload, meta, ct) =>
        {
            meta.Headers!.TryGetValue("x-trace-tag", out var val);
            observedHeader.TrySetResult(val);
            return ValueTask.FromResult(TransportAckResult.Ack);
        }, new TransportSubscriptionOptions());

        var mutableHeaders = new Dictionary<string, string> { ["x-trace-tag"] = "immutable-v1" };
        var publisher = sp.GetRequiredService<IMessagePublisher>();

        var pubResult = await publisher.PublishAsync(
            new ForensicOrderV1("ORD-1", 10m, DateTimeOffset.UtcNow),
            new MessagePublishOptions { Headers = mutableHeaders });
        pubResult.IsSuccess.Should().BeTrue();

        mutableHeaders["x-trace-tag"] = "tampered-after-publish";
        mutableHeaders["x-injected"] = "late-mutation";

        var receivedValue = await observedHeader.Task.WaitAsync(TimeSpan.FromSeconds(5));
        receivedValue.Should().Be("immutable-v1");
    }

    // ELM-ADV-004: MessageEnvelope<T>.Create preserves custom headers and strips reserved envelope keys
    [Fact]
    public void MessageEnvelopeCreate_WithCustomAndReservedHeaders_PreservesCustomHeadersAndSanitizesReservedOnes()
    {
        var headers = new Dictionary<string, string>
        {
            ["x-custom-source"] = "erp-billing",
            ["tenant-id"] = "spoofed-tenant"
        };

        var envelope = MessageEnvelope<ForensicOrderV1>.Create(
            payload: new ForensicOrderV1("ORD-4", 99.95m, DateTimeOffset.UtcNow),
            messageType: "forensic.order.v1",
            correlationId: "corr-004",
            causationId: "caus-004",
            traceParent: null,
            tenantId: "authentic-tenant",
            partitionKey: "ORD-4",
            schemaVersion: 1,
            headers: headers,
            messageId: "deterministic-msg-004");

        envelope.Metadata.MessageId.Should().Be("deterministic-msg-004");
        envelope.Metadata.TenantId.Should().Be("authentic-tenant");
        envelope.Metadata.Headers.Should().NotBeNull();
        envelope.Metadata.Headers!.Should().ContainKey("x-custom-source").WhoseValue.Should().Be("erp-billing");
        envelope.Metadata.Headers.Should().NotContainKey("tenant-id");
    }

    // ELM-ADV-005: MessageContext throws ObjectDisposedException on every member after pool return
    [Fact]
    public void MessageContext_AfterReturnToObjectPool_ThrowsObjectDisposedExceptionAcrossAllMembers()
    {
        var pool = new DefaultObjectPoolProvider().Create(new MessageContextPooledObjectPolicy());
        using var sp = new ServiceCollection().BuildServiceProvider();

        var ctx = pool.Get();
        ctx.Initialize(TransportMessageMetadata.Create("forensic.order.v1"), sp, CancellationToken.None, "payload");
        ctx.Items["key"] = "secret";

        pool.Return(ctx);

        Action readMeta = () => _ = ctx.Metadata;
        Action readSp = () => _ = ctx.ServiceProvider;
        Action readMsg = () => _ = ctx.Message;
        Action writeMsg = () => ctx.Message = "late";
        Action readItems = () => _ = ctx.Items;
        Action readCt = () => _ = ctx.CancellationToken;
        Action writeCt = () => ctx.CancellationToken = CancellationToken.None;

        readMeta.Should().Throw<ObjectDisposedException>();
        readSp.Should().Throw<ObjectDisposedException>();
        readMsg.Should().Throw<ObjectDisposedException>();
        writeMsg.Should().Throw<ObjectDisposedException>();
        readItems.Should().Throw<ObjectDisposedException>();
        readCt.Should().Throw<ObjectDisposedException>();
        writeCt.Should().Throw<ObjectDisposedException>();
    }

    // ELM-ADV-006: Concurrent first access to MessageContext.Items from parallel subtasks
    [Fact]
    public async Task MessageContextItems_UnderConcurrentFirstTouchAcrossParallelTasks_PreservesSingleDictionaryAndAllEntries()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var ctx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1"), sp);
        using var barrier = new Barrier(16);

        var dicts = new ConcurrentBag<IDictionary<string, object?>>();
        var tasks = Enumerable.Range(0, 16).Select(i => Task.Run(() =>
        {
            barrier.SignalAndWait();
            var items = ctx.Items;
            items[$"k-{i}"] = i;
            dicts.Add(items);
        })).ToArray();

        await Task.WhenAll(tasks);

        dicts.Distinct().Should().HaveCount(1);
        ctx.Items.Should().HaveCount(16);
    }

    // ELM-ADV-007: MessageContext<T> value-type upcasting transition without InvalidCastException
    [Fact]
    public void MessageContextOfValueType_WhenUpcastReplacesPayloadWithNewContractType_TransitionsCleanlyWithoutInvalidCastException()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var typedCtx = new MessageContext<ForensicStockStructV1>();
        var initial = new ForensicStockStructV1(Guid.CreateVersion7(), 5);
        typedCtx.Initialize(TransportMessageMetadata.Create("forensic.stock.struct.v1"), sp, CancellationToken.None);
        typedCtx.Value = initial;

        var upgraded = new ForensicOrderV2("SKU-UPGRADED", 50m, DateTimeOffset.UtcNow);
        typedCtx.Message = upgraded;

        typedCtx.HasOverriddenMessage.Should().BeTrue();
        typedCtx.Message.Should().BeSameAs(upgraded);

        typedCtx.Reset();
        Action afterReset = () => _ = typedCtx.Message;
        afterReset.Should().Throw<ObjectDisposedException>();
    }

    // ELM-ADV-020 & ELM-ADV-021: AddOptions() does NOT eclipse IJsonTypeInfoResolver and multiple resolvers combine cleanly
    [Fact]
    public void NativeAotJsonSerializer_WithAddOptionsAndMultipleModuleResolvers_CombinesAllSourceGeneratedContextsWithoutEclipse()
    {
        var services = new ServiceCollection();
        services.AddOptions();
        services.AddMessaging();
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleBJsonContext.Default);

        using var sp = services.BuildServiceProvider();
        var optionsInstance = sp.GetRequiredService<IOptions<JsonSerializerOptions>>();
        optionsInstance.Value.TypeInfoResolver.Should().BeNull();

        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var orderBytes = serializer.Serialize(new ForensicOrderV1("ORD-20", 123.45m, DateTimeOffset.UtcNow));
        var partitionedBytes = serializer.Serialize(new ForensicPartitionedOrder(Guid.CreateVersion7(), "tenant-a"));

        serializer.Deserialize<ForensicOrderV1>(orderBytes).OrderId.Should().Be("ORD-20");
        serializer.Deserialize<ForensicPartitionedOrder>(partitionedBytes).Tenant.Should().Be("tenant-a");
    }

    // ELM-ADV-022 & ELM-ADV-023: Hostile JSON payloads (0-byte, "null", truncated, invalid UTF-8, UTF-8 BOM, 128-depth, $type gadget)
    [Fact]
    public async Task Dispatcher_WithHostilePayloadsAndPolymorphicGadgetAttempt_TranslatesCleanlyToDeserializationFailedOrIgnoresGadget()
    {
        var received = new ConcurrentQueue<ForensicOrderV3>();
        var services = new ServiceCollection();
        services.AddSingleton(received);
        services.AddMessaging();
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageHandler<ForensicOrderV3, RecordingOrderV3Handler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var meta = TransportMessageMetadata.Create("forensic.order.v3");

        // 0 bytes, literal "null", truncated JSON, invalid UTF-8, and 128-level nested JSON
        var deepNested = new StringBuilder();
        for (int i = 0; i < 128; i++) deepNested.Append("{\"a\":");
        deepNested.Append('1');
        for (int i = 0; i < 128; i++) deepNested.Append('}');

        ReadOnlyMemory<byte>[] invalidPayloads =
        [
            ReadOnlyMemory<byte>.Empty,
            Encoding.UTF8.GetBytes("null"),
            Encoding.UTF8.GetBytes("{\"orderId\":\"ORD-1\""),
            new byte[] { 0xFF, 0xFE, 0xC3, 0x28 },
            Encoding.UTF8.GetBytes(deepNested.ToString())
        ];

        foreach (var badPayload in invalidPayloads)
        {
            var res = await dispatcher.DispatchAsync(meta.MessageType, badPayload, meta, sp);
            res.IsFailure.Should().BeTrue();
            res.Error.Code.Should().Be("Messaging.DeserializationFailed");
        }

        // UTF-8 BOM + $type gadget injection attempt must NOT instantiate System.Diagnostics.Process
        var bom = Encoding.UTF8.GetPreamble();
        var gadgetJson = Encoding.UTF8.GetBytes(
            "{\"$type\":\"System.Diagnostics.Process, System.Diagnostics.Process\",\"orderId\":\"ORD-SAFE\",\"amount\":42.50,\"createdAtUtc\":\"2026-12-13T00:00:00Z\",\"currency\":\"USD\",\"status\":1,\"region\":\"EU\"}");
        var bomPayload = new byte[bom.Length + gadgetJson.Length];
        Buffer.BlockCopy(bom, 0, bomPayload, 0, bom.Length);
        Buffer.BlockCopy(gadgetJson, 0, bomPayload, bom.Length, gadgetJson.Length);

        var safeRes = await dispatcher.DispatchAsync(meta.MessageType, bomPayload, meta, sp);
        safeRes.IsSuccess.Should().BeTrue();
        received.TryDequeue(out var parsed).Should().BeTrue();
        parsed!.OrderId.Should().Be("ORD-SAFE");
        parsed.Amount.Should().Be(42.50m);
    }

    // ELM-ADV-024: Rolling deployment V1 <-> V2 forward/backward JSON compatibility with decimal precision & UTC DateTimeOffset
    [Fact]
    public void NativeAotJsonSerializer_BetweenV1AndV2Schemas_PreservesDecimalPrecisionAndBackwardForwardCompatibility()
    {
        var serializer = new NativeAotJsonSerializer(ForensicModuleAJsonContext.Default);
        var ts = new DateTimeOffset(2026, 12, 13, 15, 30, 45, TimeSpan.Zero);
        const decimal exactDecimal = 9876543210.12345678m;

        // V2 producer -> V1 consumer (ignores unknown fields & new enum integer values)
        var v2Bytes = serializer.Serialize(new ForensicOrderV2("ORD-24", exactDecimal, ts, "EUR", Status: 99));
        var asV1 = serializer.Deserialize<ForensicOrderV1>(v2Bytes);
        asV1.Amount.Should().Be(exactDecimal);
        asV1.CreatedAtUtc.Should().Be(ts);

        // V1 producer -> V2 consumer (populates defaults cleanly)
        var v1Bytes = serializer.Serialize(new ForensicOrderV1("ORD-24B", exactDecimal, ts));
        var asV2 = serializer.Deserialize<ForensicOrderV2>(v1Bytes);
        asV2.Amount.Should().Be(exactDecimal);
        asV2.Currency.Should().Be("USD");
        asV2.Status.Should().Be(1);
    }

    // ELM-ADV-025 & ELM-ADV-028: Multi-hop V1 -> V2 -> V3 upcasting and automatic consumer subscription to legacy V1 destination
    [Fact]
    public async Task UpcastingPipeline_WithMultiHopV1ToV2ToV3Chain_SubscribesLegacyDestinationAndDeliversUpgradedV3()
    {
        var sink = new ConcurrentQueue<ForensicOrderV3>();
        var services = new ServiceCollection();
        services.AddSingleton(sink);
        services.AddMessaging(o => o.AddUpcasting());
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        services.AddMessageUpcaster<ForensicOrderV2, ForensicOrderV3, OrderV2ToV3Upcaster>();
        services.AddMessageHandler<ForensicOrderV3, RecordingOrderV3Handler>();

        using var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();
        await consumer.StartAsync();

        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var publishResult = await publisher.PublishAsync(new ForensicOrderV1("ORD-UP-25", 777.88m, DateTimeOffset.UtcNow));
        publishResult.IsSuccess.Should().BeTrue();

        var deadline = DateTime.UtcNow.AddSeconds(3);
        while (sink.IsEmpty && DateTime.UtcNow < deadline)
        {
            await Task.Delay(15);
        }

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();

        sink.TryDequeue(out var delivered).Should().BeTrue();
        delivered!.OrderId.Should().Be("ORD-UP-25");
        delivered.Amount.Should().Be(777.88m);
        delivered.Currency.Should().Be("USD");
        delivered.Region.Should().Be("US-EAST");
    }

    // ELM-ADV-026: Cyclic V1 -> V2 -> V1 upcaster registration fails deterministically without infinite loop
    [Fact]
    public async Task Dispatcher_WhenCyclicUpcastersRegistered_TerminatesDeterministicallyWithUpcastCycleDetected()
    {
        var sink = new ConcurrentQueue<ForensicOrderV3>();
        var services = new ServiceCollection();
        services.AddSingleton(sink);
        services.AddMessaging(o => o.AddUpcasting());
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        services.AddMessageUpcaster<ForensicOrderV2, ForensicOrderV1, OrderV2ToV1CyclicUpcaster>();
        services.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();
        services.AddSingleton(new ConcurrentQueue<string>());

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new ForensicOrderV1("CYCLE-1", 10m, DateTimeOffset.UtcNow));
        var result = await dispatcher.DispatchAsync("forensic.order.v1", payload, TransportMessageMetadata.Create("forensic.order.v1"), sp)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(3));
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.UpcastCycleDetected");

        // When V1 has no direct handler registered and upcasters form a cycle V1 -> V2 -> V1:
        var servicesCycleOnly = new ServiceCollection();
        servicesCycleOnly.AddMessaging(o => o.AddUpcasting());
        servicesCycleOnly.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        servicesCycleOnly.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        servicesCycleOnly.AddMessageUpcaster<ForensicOrderV2, ForensicOrderV1, OrderV2ToV1CyclicUpcaster>();
        using var sp2 = servicesCycleOnly.BuildServiceProvider();
        var cycleResult = await sp2.GetRequiredService<IMessageDispatcher>()
            .DispatchAsync("forensic.order.v1", payload, TransportMessageMetadata.Create("forensic.order.v1"), sp2)
            .AsTask()
            .WaitAsync(TimeSpan.FromSeconds(3));

        cycleResult.IsFailure.Should().BeTrue();
        cycleResult.Error.Code.Should().Be("Messaging.UpcastCycleDetected");
    }

    // ELM-ADV-027: Registered AddMessageUpcaster without options.AddUpcasting() returns diagnostic Messaging.UpcastingNotConfigured
    [Fact]
    public async Task Dispatcher_WhenUpcasterRegisteredWithoutAddUpcastingMiddleware_ReturnsUpcastingNotConfiguredError()
    {
        var services = new ServiceCollection();
        services.AddSingleton(new ConcurrentQueue<ForensicOrderV3>());
        services.AddMessaging(); // Intentionally omitted o.AddUpcasting()
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        services.AddMessageUpcaster<ForensicOrderV2, ForensicOrderV3, OrderV2ToV3Upcaster>();
        services.AddMessageHandler<ForensicOrderV3, RecordingOrderV3Handler>();

        using var sp = services.BuildServiceProvider();
        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();

        var v1Payload = serializer.Serialize(new ForensicOrderV1("ORD-NO-MW", 55m, DateTimeOffset.UtcNow));
        var result = await dispatcher.DispatchAsync("forensic.order.v1", v1Payload, TransportMessageMetadata.Create("forensic.order.v1"), sp);

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.UpcastingNotConfigured");
    }

    // ELM-ADV-029: MessagePublisher handles serializer failure with Messaging.SerializationFailed, Error span status, and zero MessagesPublished
    [Fact]
    public async Task PublishAsync_WhenSerializerThrowsException_ReturnsSerializationFailedMarksActivityErrorAndIncrementsFailedCounter()
    {
        var brokenSerializer = Substitute.For<IMessageSerializer>();
        brokenSerializer.Serialize(Arg.Any<ForensicOrderV1>()).Returns(_ => throw new InvalidOperationException("Corrupt contract state"));

        var transport = Substitute.For<IMessageTransport>();
        var publisher = new MessagePublisher(transport, brokenSerializer);

        long publishedDelta = 0;
        long failedDelta = 0;
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Meter.Name == MessagingDiagnostics.MeterName)
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
        {
            if (instrument.Name == "messaging.publish.messages") Interlocked.Add(ref publishedDelta, measurement);
            if (instrument.Name == "messaging.publish.failed.messages") Interlocked.Add(ref failedDelta, measurement);
        });
        meterListener.Start();

        Activity? capturedSpan = null;
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == MessagingDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => capturedSpan = a
        };
        ActivitySource.AddActivityListener(activityListener);

        var result = await publisher.PublishAsync(new ForensicOrderV1("ORD-29", 10m, DateTimeOffset.UtcNow));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.SerializationFailed");
        publishedDelta.Should().Be(0);
        failedDelta.Should().Be(1);
        capturedSpan.Should().NotBeNull();
        capturedSpan!.Status.Should().Be(ActivityStatusCode.Error);
    }

    // ELM-ADV-030: PartitionKeyExtractor fallback without generated resolver formats Guid deterministically as 32-char hex
    [Fact]
    public async Task PublishAsync_WithoutGeneratedResolver_ExtractsGuidPartitionKeyUsingCanonical32CharHexFormat()
    {
        var capturedMeta = new List<TransportMessageMetadata>();
        var transport = Substitute.For<IMessageTransport>();
        transport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Do<TransportMessageMetadata>(m => capturedMeta.Add(m)), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var publisher = new MessagePublisher(transport, new NativeAotJsonSerializer(ForensicModuleBJsonContext.Default));
        var orderId = Guid.CreateVersion7();

        var result = await publisher.PublishAsync(new ForensicPartitionedOrder(orderId, "tenant-x"));
        result.IsSuccess.Should().BeTrue();
        capturedMeta.Should().ContainSingle();
        capturedMeta[0].PartitionKey.Should().Be(orderId.ToString("N"));
    }

    // ELM-ADV-031, ELM-ADV-032 & ELM-ADV-033 (CP-02, CP-03): Batch edge cases, partial sequential fallback diagnostics, and deterministic Outbox MessageId replay
    [Fact]
    public async Task PublishBatchAsync_OnEmptySingleNullAndPartialSequentialFallback_ReportsExactPartialFailureAndSupportsOutboxMessageId()
    {
        var transport = Substitute.For<IMessageTransport>(); // Intentionally NOT IBatchMessageTransport -> exercises sequential fallback
        int callCount = 0;
        var emittedIds = new List<string>();
        transport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                int idx = Interlocked.Increment(ref callCount);
                var meta = ci.ArgAt<TransportMessageMetadata>(2);
                if (idx == 6)
                {
                    return ValueTask.FromResult(Result.Failure(Error.Failure("Transport.Disconnected", "Broker link dropped at #6")));
                }

                emittedIds.Add(meta.MessageId);
                return ValueTask.FromResult(Result.Success());
            });

        var publisher = new MessagePublisher(transport, new NativeAotJsonSerializer(ForensicModuleAJsonContext.Default));

        // Empty batch
        (await publisher.PublishBatchAsync(Array.Empty<ForensicOrderV1>())).IsSuccess.Should().BeTrue();

        // Single-element batch with deterministic Outbox MessageId
        var outboxRes = await publisher.PublishAsync(
            new ForensicOrderV1("ORD-OUTBOX", 15m, DateTimeOffset.UtcNow),
            new MessagePublishOptions { MessageId = "outbox-fixed-id-0001" });
        outboxRes.IsSuccess.Should().BeTrue();
        emittedIds[0].Should().Be("outbox-fixed-id-0001");

        // Reset counter for 10-item partial failure at #6
        callCount = 0;
        emittedIds.Clear();
        var batch10 = Enumerable.Range(1, 10)
            .Select(i => new ForensicOrderV1($"ORD-{i}", i * 10m, DateTimeOffset.UtcNow))
            .ToArray();

        var partialResult = await publisher.PublishBatchAsync(batch10);
        partialResult.IsFailure.Should().BeTrue();
        emittedIds.Should().HaveCount(5);
        partialResult.Error.Description.Should().Contain("5");

        // Interleaved null element guard
        var batchWithNull = new ForensicOrderV1[] { new("ORD-OK", 1m, DateTimeOffset.UtcNow), null! };
        Func<Task> nullBatchAct = async () => await publisher.PublishBatchAsync(batchWithNull);
        var nullCheck = await Record.ExceptionAsync(nullBatchAct);
        // Either throws ArgumentException/ArgumentNullException or returns clean Result.Failure without NullReferenceException
        if (nullCheck is not null)
        {
            nullCheck.Should().NotBeOfType<NullReferenceException>();
        }
    }

    // ELM-ADV-034 & ELM-ADV-086: 10,000 random unknown message types return HandlerNotFound and collapse OTel tags to "_unknown"
    [Fact]
    public async Task Consumer_WhenFloodedWithTenThousandUnknownMessageTypes_CollapsesMetricCardinalityToSingleUnknownBucket()
    {
        var observedTagValues = new ConcurrentDictionary<string, long>(StringComparer.Ordinal);
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (instrument.Name == "messaging.receive.messages")
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, measurement, tags, _) =>
        {
            foreach (var tag in tags)
            {
                if (tag.Key == MessagingDiagnostics.TagMessageType && tag.Value is string val)
                {
                    observedTagValues.AddOrUpdate(val, measurement, (_, prev) => prev + measurement);
                }
            }
        });
        meterListener.Start();

        var services = new ServiceCollection();
        services.AddSingleton(new ConcurrentQueue<string>());
        services.AddMessaging();
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();

        using var sp = services.BuildServiceProvider();
        var transport = sp.GetRequiredService<IMessageTransport>();
        var consumer = sp.GetRequiredService<IMessageConsumer>();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();

        // Verify direct dispatch returns HandlerNotFound
        var direct = await dispatcher.DispatchAsync(
            "attack.unregistered.type",
            Encoding.UTF8.GetBytes("{}"),
            TransportMessageMetadata.Create("attack.unregistered.type"),
            sp);
        direct.IsFailure.Should().BeTrue();
        direct.Error.Code.Should().Be("Messaging.HandlerNotFound");

        // Capture consumer handler via mock transport and fire 10,000 unique attacker message types
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? rawCallback = null;
        var mockTransport = Substitute.For<IMessageTransport>();
        mockTransport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => rawCallback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var isolatedConsumer = new MessageConsumer(
            mockTransport,
            dispatcher,
            sp.GetRequiredService<IServiceScopeFactory>(),
            subscribedDestinations: ["forensic.order.v1"]);
        await isolatedConsumer.StartAsync();

        var emptyJson = Encoding.UTF8.GetBytes("{}");
        for (int i = 0; i < 10_000; i++)
        {
            var attackMeta = TransportMessageMetadata.Create($"attack-type-{i:D5}");
            await rawCallback!(emptyJson, attackMeta, CancellationToken.None);
        }

        observedTagValues.Keys.Should().NotContain(k => k.StartsWith("attack-type-", StringComparison.Ordinal));
        observedTagValues.Should().ContainKey(MessagingDiagnostics.UnknownMessageTypeTag);
        observedTagValues[MessagingDiagnostics.UnknownMessageTypeTag].Should().BeGreaterThanOrEqualTo(10_000);
    }

    // ELM-ADV-035 & ELM-ADV-036: Multi-handler execution with MessageDeduplicationMiddleware + partial failure isolation
    [Fact]
    public async Task Dispatcher_WithMultipleHandlersAndDeduplicationEnabled_ExecutesBothHandlersOnceAndSuppressesRedelivery()
    {
        var executionLog = new ConcurrentQueue<string>();
        var services = new ServiceCollection();
        services.AddSingleton(executionLog);
        services.AddMessaging(o => o.AddDeduplication());
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();
        services.AddMessageHandler<ForensicOrderV1, SecondOrderV1Handler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new ForensicOrderV1("ORD-MULTI-35", 100m, DateTimeOffset.UtcNow));
        var meta = TransportMessageMetadata.Create("forensic.order.v1", null, null, null, "tenant-1", null, 1, null, "msg-multi-35");

        var firstDelivery = await dispatcher.DispatchAsync(meta.MessageType, payload, meta, sp);
        firstDelivery.IsSuccess.Should().BeTrue();
        executionLog.ToArray().Should().BeEquivalentTo(["H1:ORD-MULTI-35", "H2:ORD-MULTI-35"]);

        // Duplicate delivery must suppress BOTH handlers
        var duplicateDelivery = await dispatcher.DispatchAsync(meta.MessageType, payload, meta, sp);
        duplicateDelivery.IsSuccess.Should().BeTrue();
        executionLog.Should().HaveCount(2);

        // ELM-ADV-036: Partial failure when Handler #2 fails returns Messaging.DispatchFailed
        var partialLog = new ConcurrentQueue<string>();
        var partialServices = new ServiceCollection();
        partialServices.AddSingleton(partialLog);
        partialServices.AddMessaging();
        partialServices.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        partialServices.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();
        partialServices.AddMessageHandler<ForensicOrderV1, FailingSecondOrderV1Handler>();

        using var spPartial = partialServices.BuildServiceProvider();
        var partialResult = await spPartial.GetRequiredService<IMessageDispatcher>().DispatchAsync(meta.MessageType, payload, meta, spPartial);
        partialResult.IsFailure.Should().BeTrue();
        partialResult.Error.Code.Should().Be("Messaging.DispatchFailed");
        partialLog.Should().ContainSingle().Which.Should().Be("H1:ORD-MULTI-35");
    }

    // ELM-ADV-037: EnableMessageContextPooling with 200 concurrent mixed record and record struct dispatches
    [Fact]
    public async Task Dispatcher_WithMessageContextPoolingAnd200ConcurrentMixedReferenceAndValuePayloads_NeverCorruptsContextState()
    {
        var orderLog = new ConcurrentQueue<string>();
        var structBag = new ConcurrentBag<Guid>();

        var services = new ServiceCollection();
        services.AddSingleton(orderLog);
        services.AddSingleton(structBag);
        services.AddMessaging(o => o.EnableMessageContextPooling(maximumRetained: 4));
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();
        services.AddMessageHandler<ForensicStockStructV1, StructStockHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var tasks = Enumerable.Range(0, 200).Select(async i =>
        {
            using var scope = sp.CreateScope();
            if (i % 2 == 0)
            {
                var bytes = serializer.Serialize(new ForensicOrderV1($"ORD-POOL-{i}", i, DateTimeOffset.UtcNow));
                var res = await dispatcher.DispatchAsync("forensic.order.v1", bytes, TransportMessageMetadata.Create("forensic.order.v1"), scope.ServiceProvider);
                res.IsSuccess.Should().BeTrue();
            }
            else
            {
                var bytes = serializer.Serialize(new ForensicStockStructV1(Guid.CreateVersion7(), i));
                var res = await dispatcher.DispatchAsync("forensic.stock.struct.v1", bytes, TransportMessageMetadata.Create("forensic.stock.struct.v1"), scope.ServiceProvider);
                res.IsSuccess.Should().BeTrue();
            }
        });

        await Task.WhenAll(tasks);

        orderLog.Should().HaveCount(100);
        structBag.Should().HaveCount(100);
    }

    // ELM-ADV-038, ELM-ADV-039 (INV-03, CP-10) & ELM-ADV-040: Consumer settlement semantics with/without custom IDeadLetterQueue and on DLQ failure
    [Fact]
    public async Task Consumer_SettlementAcrossValidationNoDlqFailedDlqAndSuccessfulCustomDlq_PreservesInv03AndPreventsDoubleDlq()
    {
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? callback = null;
        var mockTransport = Substitute.For<IMessageTransport>();
        mockTransport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => callback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var failingDispatcher = Substitute.For<IMessageDispatcher>();
        failingDispatcher.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Validation("Order.Invalid", "Amount must be positive."))));

        // Case 1 (ELM-ADV-038): No IDeadLetterQueue registered -> defaults to NackRequeue (at-least-once safety), and NonRetryableFailureAckResult routes Validation directly to DeadLetter
        using var spNoDlq = new ServiceCollection().BuildServiceProvider();
        var consumerNoDlq = new MessageConsumer(mockTransport, failingDispatcher, spNoDlq.GetRequiredService<IServiceScopeFactory>(), ["forensic.order.v1"]);
        await consumerNoDlq.StartAsync();
        var ackNoDlq = await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None);
        ackNoDlq.Should().Be(TransportAckResult.NackRequeue);

        var consumerValidationDlq = new MessageConsumer(
            mockTransport,
            failingDispatcher,
            spNoDlq.GetRequiredService<IServiceScopeFactory>(),
            ["forensic.order.v1"],
            options: Options.Create(new MessageConsumerOptions { NonRetryableFailureAckResult = TransportAckResult.DeadLetter }));
        await consumerValidationDlq.StartAsync();
        var ackValidationNoDlq = await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None);
        ackValidationNoDlq.Should().Be(TransportAckResult.DeadLetter);

        // Case 2 (ELM-ADV-039 / INV-03 / CP-10): IDeadLetterQueue throws TimeoutException -> MUST return NackRequeue so message is NOT lost!
        var throwingDlq = Substitute.For<IDeadLetterQueue>();
        throwingDlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata?>(), Arg.Any<CancellationToken>())
            .Returns<ValueTask<Result>>(_ => throw new TimeoutException("DLQ storage timed out"));

        using var spThrowingDlq = new ServiceCollection().AddSingleton(throwingDlq).BuildServiceProvider();
        var consumerThrowingDlq = new MessageConsumer(mockTransport, failingDispatcher, spThrowingDlq.GetRequiredService<IServiceScopeFactory>(), ["forensic.order.v1"]);
        await consumerThrowingDlq.StartAsync();
        var ackFailedDlq = await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None);
        ackFailedDlq.Should().Be(TransportAckResult.NackRequeue);

        // Case 3 (ELM-ADV-040): Custom IDeadLetterQueue succeeds -> returns TransportAckResult.Ack so Azure Service Bus / RabbitMQ do NOT duplicate into native $DeadLetterQueue!
        var succeedingDlq = Substitute.For<IDeadLetterQueue>();
        succeedingDlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        using var spSuccessDlq = new ServiceCollection().AddSingleton(succeedingDlq).BuildServiceProvider();
        var consumerSuccessDlq = new MessageConsumer(mockTransport, failingDispatcher, spSuccessDlq.GetRequiredService<IServiceScopeFactory>(), ["forensic.order.v1"]);
        await consumerSuccessDlq.StartAsync();
        var ackSuccessDlq = await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None);
        ackSuccessDlq.Should().Be(TransportAckResult.Ack);
    }

    // ELM-ADV-041 & ELM-ADV-042 (CP-15): Concurrent StartAsync idempotency and TOCTOU-free StopReceivingAsync + DrainInFlightMessagesAsync
    [Fact]
    public async Task Consumer_UnderConcurrentStartAndInterleavedStopDrain_SubscribesOnceAndDrainsActiveHandlerBeforeShutdown()
    {
        int subscribeCalls = 0;
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? callback = null;
        var mockTransport = Substitute.For<IMessageTransport>();
        mockTransport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => callback = cb),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref subscribeCalls);
                return ValueTask.FromResult(Result.Success());
            });

        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowHandlerExit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var slowDispatcher = Substitute.For<IMessageDispatcher>();
        slowDispatcher.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<Result>(WaitSlowHandlerAsync()));

        async Task<Result> WaitSlowHandlerAsync()
        {
            handlerEntered.TrySetResult();
            await allowHandlerExit.Task;
            return Result.Success();
        }

        using var sp = new ServiceCollection().BuildServiceProvider();
        using var consumer = new MessageConsumer(mockTransport, slowDispatcher, sp.GetRequiredService<IServiceScopeFactory>(), ["forensic.order.v1"]);

        // Concurrent StartAsync from 16 threads -> only 1 subscription executed
        await Task.WhenAll(Enumerable.Range(0, 16).Select(_ => consumer.StartAsync().AsTask()));
        subscribeCalls.Should().Be(1);

        var inFlightTask = Task.Run(async () => await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None));
        await handlerEntered.Task.WaitAsync(TimeSpan.FromSeconds(3));

        await consumer.StopReceivingAsync();
        var drainTask = consumer.DrainInFlightMessagesAsync().AsTask();
        drainTask.IsCompleted.Should().BeFalse();

        // Any new arrival while draining is rejected with NackRequeue
        var postStopAck = await callback!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"), CancellationToken.None);
        postStopAck.Should().Be(TransportAckResult.NackRequeue);

        allowHandlerExit.TrySetResult();
        await drainTask.WaitAsync(TimeSpan.FromSeconds(3));
        (await inFlightTask).Should().Be(TransportAckResult.Ack);
        consumer.InFlightCount.Should().Be(0);
    }

    // ELM-ADV-043: Modular AddMessaging calls do not multiply RetryMiddleware or CircuitBreakerMiddleware
    [Fact]
    public void AddMessaging_CalledFromMultipleModulesWithRetryAndCircuitBreaker_DeduplicatesStatefulMiddlewares()
    {
        var services = new ServiceCollection();
        services.AddMessaging(o =>
        {
            o.AddRetry(r => r.MaxRetries = 2);
            o.AddCircuitBreaker();
            o.AddHandlerTimeout(TimeSpan.FromSeconds(5));
            o.AddUpcasting();
            o.AddDeduplication();
        });
        services.AddMessaging(o =>
        {
            o.AddRetry(r => r.MaxRetries = 3);
            o.AddCircuitBreaker();
            o.AddHandlerTimeout(TimeSpan.FromSeconds(10));
            o.AddUpcasting();
            o.AddDeduplication();
        });

        using var sp = services.BuildServiceProvider();
        var middlewares = sp.GetServices<IMessageMiddleware>().ToList();

        middlewares.OfType<RetryMiddleware>().Should().ContainSingle();
        middlewares.OfType<CircuitBreakerMiddleware>().Should().ContainSingle();
        middlewares.OfType<HandlerTimeoutMiddleware>().Should().ContainSingle();
        middlewares.OfType<MessageUpcastingMiddleware>().Should().ContainSingle();
        middlewares.OfType<MessageDeduplicationMiddleware>().Should().ContainSingle();
    }

    // ELM-ADV-044, ELM-ADV-045 (INV-04) & ELM-ADV-046: CircuitBreaker blast radius, 1,000-message queue DLQ protection, SamplingDuration & single HalfOpen probe
    [Fact]
    public async Task CircuitBreaker_UnderOpenQueueFloodAndHalfOpenConcurrency_ProtectsAll1000MessagesFromDlqAndAllowsSingleProbe()
    {
        var clock = new ManualTimeProvider();
        var cb = new CircuitBreakerMiddleware(new CircuitBreakerOptions
        {
            FailureThreshold = 3,
            SamplingDuration = TimeSpan.FromSeconds(10),
            BreakDuration = TimeSpan.FromSeconds(30),
            TimeProvider = clock
        });

        using var sp = new ServiceCollection().BuildServiceProvider();
        var ctx = new MessageContext(TransportMessageMetadata.Create("forensic.email.noncritical"), sp);

        // ELM-ADV-046: Stale failures outside SamplingDuration reset counter instead of tripping circuit prematurely
        await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Smtp.Down", "1"))), CancellationToken.None);
        await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Smtp.Down", "2"))), CancellationToken.None);
        clock.Advance(TimeSpan.FromSeconds(15)); // Exceeds SamplingDuration (10s)
        await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Smtp.Down", "1-fresh"))), CancellationToken.None);

        // Circuit must still be Closed after 1 fresh failure!
        var probeClosed = await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        probeClosed.IsSuccess.Should().BeTrue();

        // Now trip the circuit with 3 consecutive failures within SamplingDuration
        for (int i = 0; i < 3; i++)
        {
            await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Smtp.Down", "trip"))), CancellationToken.None);
        }

        // ELM-ADV-045 / INV-04: 1,000 legitimate CriticalPayment messages arrive while circuit is Open and IDeadLetterQueue is active
        int dlqCount = 0;
        var dlq = Substitute.For<IDeadLetterQueue>();
        dlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata?>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                Interlocked.Increment(ref dlqCount);
                return ValueTask.FromResult(Result.Success());
            });

        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? callback = null;
        var mockTransport = Substitute.For<IMessageTransport>();
        mockTransport.SubscribeAsync(
            Arg.Any<string>(),
            Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cbk => callback = cbk),
            Arg.Any<TransportSubscriptionOptions>(),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var cbDispatcher = Substitute.For<IMessageDispatcher>();
        cbDispatcher.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(ci => cb.InvokeAsync(
                new MessageContext(ci.ArgAt<TransportMessageMetadata>(2), ci.ArgAt<IServiceProvider>(3)),
                (_, _) => ValueTask.FromResult(Result.Success()),
                ci.ArgAt<CancellationToken>(4)));

        using var spWithDlq = new ServiceCollection().AddSingleton(dlq).BuildServiceProvider();
        using var consumer = new MessageConsumer(mockTransport, cbDispatcher, spWithDlq.GetRequiredService<IServiceScopeFactory>(), ["forensic.payment.critical"]);
        await consumer.StartAsync();

        var paymentBytes = Encoding.UTF8.GetBytes("{}");
        for (int i = 0; i < 1_000; i++)
        {
            var ack = await callback!(paymentBytes, TransportMessageMetadata.Create("forensic.payment.critical"), CancellationToken.None);
            ack.Should().Be(TransportAckResult.NackRequeue);
        }

        dlqCount.Should().Be(0);

        // ELM-ADV-046: Advance past BreakDuration -> HalfOpen allows EXACTLY 1 probe among 50 concurrent arrivals
        clock.Advance(TimeSpan.FromSeconds(31));
        int probesEntered = 0;
        var probeGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstProbeInside = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var concurrentTasks = new List<Task<Result>>(50);
        concurrentTasks.Add(Task.Run(async () => await cb.InvokeAsync(ctx, async (_, _) =>
        {
            Interlocked.Increment(ref probesEntered);
            firstProbeInside.TrySetResult();
            await probeGate.Task;
            return Result.Success();
        }, CancellationToken.None)));

        await firstProbeInside.Task.WaitAsync(TimeSpan.FromSeconds(3));

        for (int i = 1; i < 50; i++)
        {
            concurrentTasks.Add(Task.Run(async () => await cb.InvokeAsync(ctx, (_, _) =>
            {
                Interlocked.Increment(ref probesEntered);
                return ValueTask.FromResult(Result.Success());
            }, CancellationToken.None)));
        }

        await Task.WhenAll(concurrentTasks.Skip(1));
        probesEntered.Should().Be(1);
        concurrentTasks.Skip(1).All(t => t.Result.IsFailure && t.Result.Error.Code == "Messaging.CircuitBreaker.Open").Should().BeTrue();

        probeGate.TrySetResult();
        (await concurrentTasks[0]).IsSuccess.Should().BeTrue();
    }

    // ELM-ADV-047, ELM-ADV-048 & ELM-ADV-049: RetryMaxRetries=50 shift overflow guard, Retry<->Timeout interaction, and ExceptionHandling cancellation distinction
    [Fact]
    public async Task RetryTimeoutAndExceptionMiddlewares_UnderExtremeAttemptCountTimeoutAndHostCancellation_PreserveExactErrorCodes()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var ctx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1"), sp);

        // ELM-ADV-047: MaxRetries = 50 never overflows 1L << shift into negative TimeSpan; ShouldRetry filters Validation errors
        int attempts = 0;
        var retry50 = new RetryMiddleware(new RetryOptions
        {
            MaxRetries = 50,
            InitialDelay = TimeSpan.Zero,
            MaxDelay = TimeSpan.Zero
        });

        var exhausted = await retry50.InvokeAsync(ctx, (_, _) =>
        {
            attempts++;
            return ValueTask.FromResult(Result.Failure(Error.Failure("Transient.Db", "retry me")));
        }, CancellationToken.None);

        exhausted.IsFailure.Should().BeTrue();
        attempts.Should().Be(51);

        int validationAttempts = 0;
        var filteredRetry = new RetryMiddleware(new RetryOptions
        {
            MaxRetries = 5,
            InitialDelay = TimeSpan.Zero,
            ShouldRetry = err => err.Type != ErrorType.Validation
        });
        var valRes = await filteredRetry.InvokeAsync(ctx, (_, _) =>
        {
            validationAttempts++;
            return ValueTask.FromResult(Result.Failure(Error.Validation("Invalid.Invoice", "non-retryable")));
        }, CancellationToken.None);
        valRes.IsFailure.Should().BeTrue();
        validationAttempts.Should().Be(1);

        // ELM-ADV-048: HandlerTimeoutMiddleware cancels cooperative slow handler and returns Messaging.Handler.Timeout (INV-15)
        var timeoutMw = new HandlerTimeoutMiddleware(Options.Create(new HandlerTimeoutOptions { Timeout = TimeSpan.FromMilliseconds(40) }));
        var timeoutRes = await timeoutMw.InvokeAsync(ctx, async (_, ct) =>
        {
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
            return Result.Success();
        }, CancellationToken.None);
        timeoutRes.IsFailure.Should().BeTrue();
        timeoutRes.Error.Code.Should().Be("Messaging.Handler.Timeout");

        // ELM-ADV-049: ExceptionHandlingMiddleware distinguishes internal OperationCanceledException vs cancelled host token
        var exMw = new ExceptionHandlingMiddleware();
        var internalCancelRes = await exMw.InvokeAsync(ctx, (_, _) => throw new OperationCanceledException("Internal HTTP client timeout"), CancellationToken.None);
        internalCancelRes.IsFailure.Should().BeTrue();
        internalCancelRes.Error.Code.Should().Be("Messaging.UnhandledException");

        using var hostCts = new CancellationTokenSource();
        await hostCts.CancelAsync();
        var hostCancelRes = await exMw.InvokeAsync(ctx, (_, ct) =>
        {
            ct.ThrowIfCancellationRequested();
            return ValueTask.FromResult(Result.Success());
        }, hostCts.Token);
        hostCancelRes.IsFailure.Should().BeTrue();
        hostCancelRes.Error.Code.Should().Be("Messaging.Cancelled");
    }

    // ELM-ADV-050 (CP-06), ELM-ADV-051 & ELM-ADV-052: 20-thread in-flight duplicate barrier (InFlightConflict -> NackRequeue), failure ReleaseAsync, and LRU capacity + 5,000 stress
    [Fact]
    public async Task DeduplicationAndLruStore_UnderConcurrentInFlightDuplicatesTransientFailureAndCapacityOverflow_PreventsPrematureAckAndMaintainsCapacity()
    {
        using var store = new InMemoryMessageDeduplicationStore(maxCapacity: 500);
        var dedupMw = new MessageDeduplicationMiddleware(store, Options.Create(new MessageDeduplicationOptions { RejectInFlightDuplicates = true }));
        using var sp = new ServiceCollection().BuildServiceProvider();

        var primaryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releasePrimary = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int handlerRuns = 0;

        var meta = TransportMessageMetadata.Create("forensic.order.v1", null, null, null, "tenant-a", null, 1, null, "msg-50-barrier");

        var primaryTask = Task.Run(async () =>
        {
            var ctx = new MessageContext(meta, sp);
            return await dedupMw.InvokeAsync(ctx, async (_, _) =>
            {
                Interlocked.Increment(ref handlerRuns);
                primaryEntered.TrySetResult();
                await releasePrimary.Task;
                return Result.Success();
            }, CancellationToken.None);
        });

        await primaryEntered.Task.WaitAsync(TimeSpan.FromSeconds(3));

        // 19 concurrent duplicates arrive while primary is STILL IN FLIGHT -> must return InFlightConflict (which MessageConsumer NackRequeues instead of premature Ack!)
        var duplicateTasks = Enumerable.Range(0, 19).Select(_ => Task.Run(async () =>
        {
            var ctx = new MessageContext(meta, sp);
            return await dedupMw.InvokeAsync(ctx, (_, _) =>
            {
                Interlocked.Increment(ref handlerRuns);
                return ValueTask.FromResult(Result.Success());
            }, CancellationToken.None);
        })).ToArray();

        var dupResults = await Task.WhenAll(duplicateTasks);
        dupResults.All(r => r.IsFailure && r.Error.Code == "Messaging.Deduplication.InFlightConflict").Should().BeTrue();

        releasePrimary.TrySetResult();
        (await primaryTask).IsSuccess.Should().BeTrue();
        handlerRuns.Should().Be(1);

        // Once completed, subsequent duplicate returns Result.Success() (safe to Ack!)
        var postCompleteDup = await dedupMw.InvokeAsync(new MessageContext(meta, sp), (_, _) =>
        {
            Interlocked.Increment(ref handlerRuns);
            return ValueTask.FromResult(Result.Success());
        }, CancellationToken.None);
        postCompleteDup.IsSuccess.Should().BeTrue();
        handlerRuns.Should().Be(1);

        // ELM-ADV-051: Transient failure releases claim so redelivery succeeds
        var retryMeta = TransportMessageMetadata.Create("forensic.order.v1", null, null, null, "tenant-a", null, 1, null, "msg-51-retry");
        var failAttempt = await dedupMw.InvokeAsync(new MessageContext(retryMeta, sp), (_, _) =>
            ValueTask.FromResult(Result.Failure(Error.Failure("Db.Deadlock", "transient"))), CancellationToken.None);
        failAttempt.IsFailure.Should().BeTrue();

        int redeliveryExecuted = 0;
        var redeliveryAttempt = await dedupMw.InvokeAsync(new MessageContext(retryMeta, sp), (_, _) =>
        {
            redeliveryExecuted++;
            return ValueTask.FromResult(Result.Success());
        }, CancellationToken.None);
        redeliveryAttempt.IsSuccess.Should().BeTrue();
        redeliveryExecuted.Should().Be(1);

        // ELM-ADV-052: Insert maxCapacity + 5,000 entries concurrently -> Count strictly <= 500
        await Parallel.ForEachAsync(Enumerable.Range(0, 5_500), async (i, ct) =>
        {
            var id = $"lru-stress-{i}";
            await store.TryAcquireAsync(id, TimeSpan.FromMinutes(5), ct);
            if (i % 11 == 0)
            {
                await store.ReleaseAsync(id, ct);
            }
        });

        store.Count.Should().BeLessThanOrEqualTo(500);
    }

    // ELM-ADV-058, ELM-ADV-059 (CP-14), ELM-ADV-060 & ELM-ADV-061 (CP-13): InMemoryMessageTransport full lifecycle, ChannelCapacity=1 NackRequeue non-deadlock, int.MinValue partition hash, and deferred cancellation
    [Fact]
    public async Task InMemoryTransport_UnderFullChannelNackRequeueMinHashAndDeferredDisposal_NeverDeadlocksOrOverflows()
    {
        // ELM-ADV-060: int.MinValue hash code never throws OverflowException
        try
        {
            InMemoryMessageTransport.HashCodeProviderForTesting = static _ => int.MinValue;
            long counter = 0;
            int idx = InMemoryPartitionRouter.GetPartitionIndex(ref counter, "key-min", partitionCount: 4);
            idx.Should().BeInRange(0, 3);
        }
        finally
        {
            InMemoryMessageTransport.HashCodeProviderForTesting = null;
        }

        // ELM-ADV-059 / CP-14: ChannelCapacity = 1, MaxConcurrency = 1, 2nd message fills channel while 1st returns NackRequeue -> ZERO deadlock
        var transportOpts = Options.Create(new InMemoryTransportOptions
        {
            ChannelCapacity = 1,
            FullMode = System.Threading.Channels.BoundedChannelFullMode.Wait,
            MaxDeliveryAttempts = 5
        });
        await using var transport = new InMemoryMessageTransport(transportOpts);

        // ELM-ADV-058: Publish before Subscribe returns Success (dropped with no subscribers)
        var preSub = await transport.PublishRawAsync("q-cap1", Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"));
        preSub.IsSuccess.Should().BeTrue();

        var firstInHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEnqueued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bothCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        int m1Attempts = 0;
        int completedCount = 0;

        await transport.SubscribeAsync(
            "q-cap1",
            async (_, meta, _) =>
            {
                if (meta.MessageId == "m1")
                {
                    int attempt = Interlocked.Increment(ref m1Attempts);
                    if (attempt == 1)
                    {
                        firstInHandler.TrySetResult();
                        await secondEnqueued.Task;
                        return TransportAckResult.NackRequeue;
                    }
                }

                if (Interlocked.Increment(ref completedCount) == 2)
                {
                    bothCompleted.TrySetResult();
                }

                return TransportAckResult.Ack;
            },
            new TransportSubscriptionOptions { MaxConcurrency = 1, PrefetchCount = 1 });

        await transport.PublishRawAsync("q-cap1", Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1", null, null, null, null, null, 1, null, "m1"));
        await firstInHandler.Task.WaitAsync(TimeSpan.FromSeconds(3));

        // Fill the single-slot channel with m2 while m1 is in the single consumer loop
        await transport.PublishRawAsync("q-cap1", Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1", null, null, null, null, null, 1, null, "m2"));
        secondEnqueued.TrySetResult();

        await bothCompleted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        m1Attempts.Should().Be(2);
        completedCount.Should().Be(2);

        // ELM-ADV-061 / CP-13: 100 deferred deliveries scheduled at 10s, transport disposed at 2s -> clean cancellation, zero unobserved exceptions
        var fakeClock = new ManualTimeProvider();
        var deferredTransport = new InMemoryMessageTransport(null, null, fakeClock);
        int deliveredAfterDispose = 0;
        await deferredTransport.SubscribeAsync("q-defer", (_, _, _) =>
        {
            Interlocked.Increment(ref deliveredAfterDispose);
            return ValueTask.FromResult(TransportAckResult.Ack);
        }, new TransportSubscriptionOptions());

        for (int i = 0; i < 100; i++)
        {
            var defRes = await deferredTransport.DeferRawAsync(
                "q-defer",
                Encoding.UTF8.GetBytes("{}"),
                TransportMessageMetadata.Create("forensic.order.v1"),
                TimeSpan.FromSeconds(10));
            defRes.IsSuccess.Should().BeTrue();
        }

        fakeClock.Advance(TimeSpan.FromSeconds(2));
        await deferredTransport.DisposeAsync();
        fakeClock.Advance(TimeSpan.FromSeconds(15));
        await Task.Delay(30);

        deliveredAfterDispose.Should().Be(0);

        // ELM-ADV-058: Post-dispose publish throws ObjectDisposedException
        Func<Task> postDisposeAct = async () => await deferredTransport.PublishRawAsync("q-defer", Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"));
        await postDisposeAct.Should().ThrowAsync<ObjectDisposedException>();
    }

    // ELM-ADV-083 & ELM-ADV-084: Reserved header anti-spoofing and SecretRedactor credential stripping
    [Fact]
    public void SecurityBoundaries_WhenForgedReservedHeadersOrCredentialErrorsOccur_StripsForgedHeadersAndRedactsSecrets()
    {
        var forged = new Dictionary<string, string>
        {
            ["tenant-id"] = "forged-admin-tenant",
            ["MESSAGE-TYPE"] = "AdminDropDatabase",
            ["traceparent"] = "00-forged",
            ["x-benign-header"] = "allowed"
        };

        var metadata = TransportMessageMetadata.Create(
            messageType: "forensic.order.v1",
            tenantId: "real-tenant-001",
            headers: forged);

        metadata.TenantId.Should().Be("real-tenant-001");
        metadata.MessageType.Should().Be("forensic.order.v1");
        metadata.Headers.Should().ContainSingle().Which.Key.Should().Be("x-benign-header");

        // ELM-ADV-084: SecretRedactor strips SAS keys, passwords, and AMQPS URI credentials
        var rawError = "Connection failed for Endpoint=sb://prod.servicebus.windows.net/;SharedAccessKeyName=Root;SharedAccessKey=SuperSecretKey123== and amqps://admin:MyPassw0rd!@mq.corp.local:5671/vhost;Password=PlainSecret99;sasl.password=KafkaSecret77";
        var sanitized = SecretRedactor.Sanitize(rawError);

        sanitized.Should().NotContain("SuperSecretKey123==");
        sanitized.Should().NotContain("MyPassw0rd!");
        sanitized.Should().NotContain("PlainSecret99");
        sanitized.Should().NotContain("KafkaSecret77");
        sanitized.Should().Contain("[REDACTED]");
    }

    // ELM-ADV-085: 500-tenant concurrent isolation under noisy-neighbor failures and context pooling
    [Fact]
    public async Task MultiTenantIsolation_Across500ConcurrentTenantsWithNoisyNeighborAndContextPooling_NeverLeaksTenantIdAcrossContexts()
    {
        var observedTenantMismatches = new ConcurrentBag<string>();
        var processedTenants = new ConcurrentBag<string>();

        var services = new ServiceCollection();
        services.AddMessaging(o => o.EnableMessageContextPooling(maximumRetained: 16));
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleBJsonContext.Default);
        services.AddScoped<IMessageHandler<ForensicPartitionedOrder>>(sp => new TenantVerifyingHandler(observedTenantMismatches, processedTenants));
        services.AddSingleton<IHandlerRegistration>(new HandlerRegistration<ForensicPartitionedOrder, TenantVerifyingHandler>("forensic.partitioned.order"));
        services.AddScoped<TenantVerifyingHandler>(_ => new TenantVerifyingHandler(observedTenantMismatches, processedTenants));

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        await Parallel.ForEachAsync(Enumerable.Range(0, 500), async (i, ct) =>
        {
            var tenantId = i % 10 == 0 ? "noisy-tenant" : $"tenant-{i:D4}";
            var payload = serializer.Serialize(new ForensicPartitionedOrder(Guid.CreateVersion7(), tenantId));
            var meta = TransportMessageMetadata.Create("forensic.partitioned.order", tenantId: tenantId);
            using var scope = sp.CreateScope();
            var res = await dispatcher.DispatchAsync(meta.MessageType, payload, meta, scope.ServiceProvider, ct);

            if (tenantId == "noisy-tenant")
            {
                res.IsFailure.Should().BeTrue();
            }
            else
            {
                res.IsSuccess.Should().BeTrue();
            }
        });

        observedTenantMismatches.Should().BeEmpty();
        processedTenants.Should().HaveCount(450);
    }

    private sealed class TenantVerifyingHandler : IMessageHandler<ForensicPartitionedOrder>
    {
        private readonly ConcurrentBag<string> _mismatches;
        private readonly ConcurrentBag<string> _processed;

        public TenantVerifyingHandler(ConcurrentBag<string> mismatches, ConcurrentBag<string> processed)
        {
            _mismatches = mismatches;
            _processed = processed;
        }

        public ValueTask<Result> HandleAsync(ForensicPartitionedOrder message, MessageContext context, CancellationToken cancellationToken = default)
        {
            if (!string.Equals(message.Tenant, context.Metadata.TenantId, StringComparison.Ordinal))
            {
                _mismatches.Add($"Payload={message.Tenant},Meta={context.Metadata.TenantId}");
            }

            if (message.Tenant == "noisy-tenant")
            {
                return ValueTask.FromResult(Result.Failure(Error.Failure("Tenant.Noisy", "Simulated noisy neighbor fault")));
            }

            _processed.Add(message.Tenant);
            return ValueTask.FromResult(Result.Success());
        }
    }

    // ELM-ADV-087, ELM-ADV-088 & ELM-ADV-089: W3C traceparent continuity + Version 3.0.0, dual consumer InFlightCount, and Liveness vs Readiness HealthChecks
    [Fact]
    public async Task ObservabilityAndHealthChecks_AcrossTracePropagationDualConsumersAndDisposedTransport_VerifyVersion300AndReadinessDetection()
    {
        MessagingDiagnostics.Version.Should().Be("3.0.0");

        // ELM-ADV-087: Valid W3C traceparent continuity vs malformed traceparent resilience
        var spans = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == MessagingDiagnostics.ActivitySourceName,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => spans.Enqueue(a)
        };
        ActivitySource.AddActivityListener(listener);

        using var sp = new ServiceCollection().BuildServiceProvider();
        var tracingMw = new TracingMiddleware();
        const string validTraceParent = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";

        var validMeta = TransportMessageMetadata.Create("forensic.order.v1", traceParent: validTraceParent);
        var validRes = await tracingMw.InvokeAsync(new MessageContext(validMeta, sp), (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        validRes.IsSuccess.Should().BeTrue();

        var malformedMeta = TransportMessageMetadata.Create("forensic.order.v1", traceParent: "not-a-valid-w3c-traceparent!!!");
        var malformedRes = await tracingMw.InvokeAsync(new MessageContext(malformedMeta, sp), (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        malformedRes.IsSuccess.Should().BeTrue();

        spans.Any(a => a.TraceId.ToHexString() == "4bf92f3577b34da6a3ce929d0e0e4736").Should().BeTrue();

        // ELM-ADV-088: Dual parallel MessageConsumer instances maintain non-negative accurate instance & global InFlightCount (INV-27)
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? cb1 = null;
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? cb2 = null;
        var t1 = Substitute.For<IMessageTransport>();
        var t2 = Substitute.For<IMessageTransport>();
        t1.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(c => cb1 = c), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>()).Returns(ValueTask.FromResult(Result.Success()));
        t2.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(c => cb2 = c), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>()).Returns(ValueTask.FromResult(Result.Success()));

        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bothEntered = new CountdownEvent(2);
        var disp = Substitute.For<IMessageDispatcher>();
        disp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(_ => new ValueTask<Result>(WaitDualConsumerAsync()));

        async Task<Result> WaitDualConsumerAsync()
        {
            bothEntered.Signal();
            await gate.Task;
            return Result.Success();
        }

        using var c1 = new MessageConsumer(t1, disp, sp.GetRequiredService<IServiceScopeFactory>(), ["q1"]);
        using var c2 = new MessageConsumer(t2, disp, sp.GetRequiredService<IServiceScopeFactory>(), ["q2"]);
        await c1.StartAsync();
        await c2.StartAsync();

        var run1 = Task.Run(async () => await cb1!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("q1"), CancellationToken.None));
        var run2 = Task.Run(async () => await cb2!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("q2"), CancellationToken.None));
        bothEntered.Wait(TimeSpan.FromSeconds(3)).Should().BeTrue();

        c1.InFlightCount.Should().Be(1);
        c2.InFlightCount.Should().Be(1);
        MessagingDiagnostics.InFlightCount.Should().BeGreaterThanOrEqualTo(2);

        gate.TrySetResult();
        await Task.WhenAll(run1, run2);
        c1.InFlightCount.Should().Be(0);
        c2.InFlightCount.Should().Be(0);
        MessagingDiagnostics.InFlightCount.Should().BeGreaterThanOrEqualTo(0);

        // ELM-ADV-089 (INV-28): MessagingHealthCheck distinguishes "live" vs "ready" when transport is disposed
        var inMem = new InMemoryMessageTransport();
        var publisher = new MessagePublisher(inMem, new NativeAotJsonSerializer());
        var hc = new MessagingHealthCheck(publisher, inMem, c1, Options.Create(new MessagingHealthCheckOptions { ValidateTransportReadiness = true }));

        var liveCtx = new HealthCheckContext { Registration = new HealthCheckRegistration("live", hc, null, ["live"]) };
        var readyCtx = new HealthCheckContext { Registration = new HealthCheckRegistration("ready", hc, null, ["ready"]) };

        (await hc.CheckHealthAsync(readyCtx)).Status.Should().Be(HealthStatus.Healthy);
        await inMem.DisposeAsync();
        (await hc.CheckHealthAsync(liveCtx)).Status.Should().Be(HealthStatus.Healthy);
        (await hc.CheckHealthAsync(readyCtx)).Status.Should().Be(HealthStatus.Unhealthy);
    }

    // ELM-ADV-092: 250,000-cycle publish/dispatch/upcast/dedup/pool GC Gen2 soak test
    [Fact]
    public async Task SoakTest_250000CyclesWithUpcastingDeduplicationAndContextPooling_ExhibitsBoundedFlatMemorySlope()
    {
        var sink = new ConcurrentQueue<ForensicOrderV3>();
        var services = new ServiceCollection();
        services.AddSingleton(sink);
        services.AddMessaging(o =>
        {
            o.EnableMessageContextPooling(maximumRetained: 32);
            o.AddDeduplication(d => d.MaxCapacity = 2_048);
            o.AddUpcasting();
        });
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        services.AddMessageUpcaster<ForensicOrderV2, ForensicOrderV3, OrderV2ToV3Upcaster>();
        services.AddMessageHandler<ForensicOrderV3, DrainingOrderV3Handler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<IMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var payload = serializer.Serialize(new ForensicOrderV1("SOAK-1", 10m, DateTimeOffset.UtcNow));

        // Warmup 5,000 cycles to populate bounded LRU (2,048) and ObjectPool (32)
        for (int i = 0; i < 5_000; i++)
        {
            var meta = new TransportMessageMetadata($"soak-warm-{i}", "forensic.order.v1", DateTimeOffset.UtcNow, "corr");
            await dispatcher.DispatchAsync(meta.MessageType, payload, meta, sp);
        }

        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        long baselineBytes = GC.GetTotalMemory(forceFullCollection: true);

        // Execute 250,000 full cycles
        for (int i = 0; i < 250_000; i++)
        {
            var meta = new TransportMessageMetadata($"soak-msg-{i}", "forensic.order.v1", DateTimeOffset.UtcNow, "corr");
            var res = await dispatcher.DispatchAsync(meta.MessageType, payload, meta, sp);
            if (res.IsFailure)
            {
                res.IsSuccess.Should().BeTrue();
            }
        }

        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        GC.WaitForPendingFinalizers();
        GC.Collect(2, GCCollectionMode.Forced, blocking: true, compacting: true);
        long afterSoakBytes = GC.GetTotalMemory(forceFullCollection: true);

        // Retained delta after 250,000 messages must remain strictly bounded (< 8 MB, proving zero unbounded retention)
        long retainedDelta = afterSoakBytes - baselineBytes;
        retainedDelta.Should().BeLessThan(8L * 1024 * 1024);
    }

    public sealed class DrainingOrderV3Handler : IMessageHandler<ForensicOrderV3>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV3 message, MessageContext context, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result.Success());
    }

    // ELM-ADV-097, ELM-ADV-098 & ELM-ADV-099: Idempotent concurrent 3x Dispose/DisposeAsync, ADR Negative Boundaries, and v2->v3 wire compatibility
    [Fact]
    public async Task CoreContracts_DisposalBoundariesAndWireCompatibility_EnforceAdr010To014AndShutdown()
    {
        // ELM-ADV-097: 3x concurrent Dispose() and DisposeAsync() across InMemoryMessageTransport, MessageConsumer, and InMemoryMessageDeduplicationStore
        var transport = new InMemoryMessageTransport();
        var store = new InMemoryMessageDeduplicationStore();
        using var sp = new ServiceCollection().BuildServiceProvider();
        var consumer = new MessageConsumer(transport, Substitute.For<IMessageDispatcher>(), sp.GetRequiredService<IServiceScopeFactory>());

        var disposeTasks = Enumerable.Range(0, 3).SelectMany(_ => new Task[]
        {
            Task.Run(() => transport.Dispose()),
            Task.Run(async () => await transport.DisposeAsync()),
            Task.Run(() => consumer.Dispose()),
            Task.Run(async () => await consumer.DisposeAsync()),
            Task.Run(() => store.Dispose())
        });
        await Task.WhenAll(disposeTasks);

        // ELM-ADV-098: Negative ADR boundary verification on EricksonLopez.Messaging.Abstractions & EricksonLopez.Messaging
        var abstractionsAsm = typeof(IMessage).Assembly;
        var referencedNames = abstractionsAsm.GetReferencedAssemblies().Select(a => a.Name ?? string.Empty).ToList();

        referencedNames.Should().NotContain(n =>
            n.Contains("RabbitMQ", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("Kafka", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("ServiceBus", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("AWSSDK", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("Events", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("EntityFramework", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("Dapper", StringComparison.OrdinalIgnoreCase) ||
            n.Contains("Npgsql", StringComparison.OrdinalIgnoreCase) ||
            n.StartsWith("Microsoft.Extensions.", StringComparison.OrdinalIgnoreCase));

        // ELM-ADV-099: v2.0.0 camelCase JSON + standard headers consumed cleanly by v3.0.0 consumer
        var v2WireJson = Encoding.UTF8.GetBytes("{\"orderId\":\"V2-LEGACY-99\",\"amount\":19.99,\"createdAtUtc\":\"2026-01-01T00:00:00Z\"}");
        var v2WireMeta = new TransportMessageMetadata(
            MessageId: Guid.NewGuid().ToString("N"),
            MessageType: "forensic.order.v1",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "v2-corr-99",
            SchemaVersion: 1);

        var log = new ConcurrentQueue<string>();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddMessaging();
        services.AddSingleton<IJsonTypeInfoResolver>(ForensicModuleAJsonContext.Default);
        services.AddMessageHandler<ForensicOrderV1, FirstOrderV1Handler>();
        using var v3Sp = services.BuildServiceProvider();

        var v3Result = await v3Sp.GetRequiredService<IMessageDispatcher>().DispatchAsync(v2WireMeta.MessageType, v2WireJson, v2WireMeta, v3Sp);
        v3Result.IsSuccess.Should().BeTrue();
        log.Should().ContainSingle().Which.Should().Be("H1:V2-LEGACY-99");
    }

    // ELM-ADV-101..120: 20 targeted AST branch & mutant-killing adversarial checks across core contracts and middlewares
    [Fact]
    public async Task CoreContracts_BoundaryBranchesAcrossContractsAndMiddlewares_SatisfyInvariants()
    {
        // ELM-ADV-101: ReservedMessageHeaders case-insensitivity and null/whitespace handling
        ReservedMessageHeaders.IsReserved("TENANT-ID").Should().BeTrue();
        ReservedMessageHeaders.IsReserved("TraceParent").Should().BeTrue();
        ReservedMessageHeaders.IsReserved(" ").Should().BeFalse();
        ReservedMessageHeaders.IsReserved(null).Should().BeFalse();
        ReservedMessageHeaders.SanitizeAndSnapshot(null).Should().BeNull();

        // ELM-ADV-102: DeduplicationClaim struct invariants
        var claimAcquired = new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, Guid.NewGuid(), 2);
        claimAcquired.Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        claimAcquired.ConcurrencyVersion.Should().Be(2);
        new DeduplicationClaim(DeduplicationClaimOutcome.CompletedDuplicate).Outcome.Should().Be(DeduplicationClaimOutcome.CompletedDuplicate);
        new DeduplicationClaim(DeduplicationClaimOutcome.InFlightConflict).Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);

        // ELM-ADV-103: SecretRedactor null/empty & benign string preservation
        SecretRedactor.Sanitize(null).Should().BeEmpty();
        SecretRedactor.Sanitize("Broker timeout after 5000ms on queue orders.v1").Should().Be("Broker timeout after 5000ms on queue orders.v1");

        // ELM-ADV-104: CircuitBreaker HalfOpen probe returning filtered business validation error closes circuit cleanly
        var clock = new ManualTimeProvider();
        var cb = new CircuitBreakerMiddleware(new CircuitBreakerOptions
        {
            FailureThreshold = 1,
            BreakDuration = TimeSpan.FromSeconds(5),
            TimeProvider = clock,
            FailureFilter = err => err.Type != ErrorType.Validation
        });
        using var sp = new ServiceCollection().BuildServiceProvider();
        var ctx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1"), sp);

        await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Infra.Down", "trip"))), CancellationToken.None);
        clock.Advance(TimeSpan.FromSeconds(6));

        // HalfOpen probe returns domain Validation error -> downstream responded, so circuit closes!
        var filteredProbe = await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Validation("Biz.Rule", "domain reject"))), CancellationToken.None);
        filteredProbe.IsFailure.Should().BeTrue();

        var afterClose = await cb.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        afterClose.IsSuccess.Should().BeTrue();

        // ELM-ADV-105: MessageDeduplicationMiddleware with whitespace MessageId bypasses store without throwing
        using var dedupStore = new InMemoryMessageDeduplicationStore();
        var dedupMw = new MessageDeduplicationMiddleware(dedupStore);
        var blankIdMeta = new TransportMessageMetadata("   ", "forensic.order.v1", DateTimeOffset.UtcNow, "corr");
        var blankIdRes = await dedupMw.InvokeAsync(new MessageContext(blankIdMeta, sp), (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        blankIdRes.IsSuccess.Should().BeTrue();

        // ELM-ADV-106: MessageDeduplicationMiddleware disabled option bypasses store completely
        var disabledDedup = new MessageDeduplicationMiddleware(dedupStore, Options.Create(new MessageDeduplicationOptions { Enabled = false }));
        var disabledRes = await disabledDedup.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        disabledRes.IsSuccess.Should().BeTrue();

        // ELM-ADV-107: MessagePublisher SendAsync requires non-empty destination
        var pub = new MessagePublisher(Substitute.For<IMessageTransport>(), new NativeAotJsonSerializer(ForensicModuleAJsonContext.Default));
        Func<Task> emptySendDest = async () => await pub.SendAsync(new ForensicOrderV1("ORD-107", 1m, DateTimeOffset.UtcNow), "  ", new MessageSendOptions());
        await emptySendDest.Should().ThrowAsync<ArgumentException>();

        // ELM-ADV-108: InMemoryMessageTransport MaxDeliveryAttempts breaks infinite poison requeue loop
        int poisonAttempts = 0;
        var cappedDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var cappedTransport = new InMemoryMessageTransport(Options.Create(new InMemoryTransportOptions { MaxDeliveryAttempts = 3 }));
        await cappedTransport.SubscribeAsync("q-poison", (_, _, _) =>
        {
            if (Interlocked.Increment(ref poisonAttempts) >= 3)
            {
                cappedDone.TrySetResult();
            }

            return ValueTask.FromResult(TransportAckResult.NackRequeue);
        }, new TransportSubscriptionOptions());
        await cappedTransport.PublishRawAsync("q-poison", Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("forensic.order.v1"));
        await cappedDone.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(250);
        poisonAttempts.Should().Be(3);

        // ELM-ADV-109: MessagingConsumerHostedService full StartAsync -> StopAsync graceful lifecycle
        var mockConsumer = Substitute.For<IMessageConsumer>();
        var hostedStartedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        mockConsumer.StartAsync(Arg.Any<CancellationToken>()).Returns(_ =>
        {
            hostedStartedTcs.TrySetResult();
            return ValueTask.CompletedTask;
        });
        using var hosted = new MessagingConsumerHostedService(mockConsumer);
        await hosted.StartAsync(CancellationToken.None);
        await hostedStartedTcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await hosted.StopAsync(CancellationToken.None);
        await mockConsumer.Received(1).StartAsync(Arg.Any<CancellationToken>());
        await mockConsumer.Received(1).StopReceivingAsync();
        await mockConsumer.Received(1).DrainInFlightMessagesAsync(Arg.Any<CancellationToken>());

        // ELM-ADV-110: NativeAotJsonSerializer IBufferWriter<byte> zero-copy overload produces identical UTF-8 JSON bytes
        var serializer = new NativeAotJsonSerializer(ForensicModuleAJsonContext.Default);
        var sample = new ForensicOrderV1("ORD-BUF-110", 33.33m, new DateTimeOffset(2026, 12, 13, 0, 0, 0, TimeSpan.Zero));
        var bufferWriter = new ArrayBufferWriter<byte>();
        serializer.Serialize(sample, bufferWriter);
        var fromArray = serializer.Serialize(sample);
        bufferWriter.WrittenSpan.SequenceEqual(fromArray.Span).Should().BeTrue();

        // ELM-ADV-111..120: Legacy two-method IMessageDeduplicationStore (non-lifecycle) release on failure & exception, plus functional Result.Failure from IDeadLetterQueue
        var legacyDedupStore = Substitute.For<IMessageDeduplicationStore>();
        legacyDedupStore.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>()).Returns(ValueTask.FromResult(true));
        var legacyDedupMw = new MessageDeduplicationMiddleware(legacyDedupStore);

        var legacyFailRes = await legacyDedupMw.InvokeAsync(ctx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Legacy.Fail", "fail"))), CancellationToken.None);
        legacyFailRes.IsFailure.Should().BeTrue();
        await legacyDedupStore.Received(1).ReleaseAsync(ctx.Metadata.MessageId, Arg.Any<CancellationToken>());

        Func<Task> legacyThrowAct = async () => await legacyDedupMw.InvokeAsync(ctx, (_, _) => throw new InvalidOperationException("boom"), CancellationToken.None);
        await legacyThrowAct.Should().ThrowAsync<InvalidOperationException>();
        await legacyDedupStore.Received(2).ReleaseAsync(ctx.Metadata.MessageId, Arg.Any<CancellationToken>());

        // Functional Result.Failure returned by IDeadLetterQueue triggers NackRequeue (INV-03)
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? dlqCb = null;
        var dlqMockTransport = Substitute.For<IMessageTransport>();
        dlqMockTransport.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(c => dlqCb = c), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        var dlqFailDisp = Substitute.For<IMessageDispatcher>();
        dlqFailDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Biz.Fail", "failed"))));
        var functionalFailingDlq = Substitute.For<IDeadLetterQueue>();
        functionalFailingDlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata?>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Dlq.WriteFailed", "Storage quota exceeded"))));

        using var spFuncDlq = new ServiceCollection().AddSingleton(functionalFailingDlq).BuildServiceProvider();
        using var cFuncDlq = new MessageConsumer(dlqMockTransport, dlqFailDisp, spFuncDlq.GetRequiredService<IServiceScopeFactory>(), ["q-dlq"]);
        await cFuncDlq.StartAsync();
        (await dlqCb!(Encoding.UTF8.GetBytes("{}"), TransportMessageMetadata.Create("q-dlq"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);

        // Exhaustive ReservedMessageHeaders + MessageContext / MessageContext<T> lifecycle verification
        foreach (var reserved in new[]
        {
            "message-id", "message-type", "correlation-id", "causation-id",
            "tenant-id", "traceparent", "tracestate", "partition-key",
            "content-type", "schema-version", "message-timestamp", "_elm_headers"
        })
        {
            ReservedMessageHeaders.IsReserved(reserved).Should().BeTrue($"'{reserved}' must be reserved");
            ReservedMessageHeaders.IsReserved(reserved.ToUpperInvariant()).Should().BeTrue();
        }
        ReservedMessageHeaders.SanitizeAndSnapshot(new Dictionary<string, string> { ["message-id"] = "only-reserved" }).Should().BeNull();

        var uninitCtx = new MessageContext();
        Action readUninitMeta = () => _ = uninitCtx.Metadata;
        readUninitMeta.Should().Throw<ObjectDisposedException>()
            .WithMessage("*MessageContext has completed its execution scope and been returned to the object pool.*");

        uninitCtx.Initialize(TransportMessageMetadata.Create("q-dlq"), spFuncDlq, CancellationToken.None, "m1");
        uninitCtx.Items["leak-test"] = 123;
        uninitCtx.Reset();
        uninitCtx.Initialize(TransportMessageMetadata.Create("q-dlq"), spFuncDlq, CancellationToken.None, "m2");
        uninitCtx.Items.Count.Should().Be(0, "Reset() must clear initialized Items dictionary");

        var typedCtx = new MessageContext<int>();
        Action setUninitTyped = () => typedCtx.Message = 7;
        setUninitTyped.Should().Throw<ObjectDisposedException>();

        typedCtx.Initialize(TransportMessageMetadata.Create("q-dlq"), spFuncDlq, CancellationToken.None);
        Action setNullTyped = () => typedCtx.Message = null;
        setNullTyped.Should().Throw<ArgumentNullException>();

        var upcastOverride = new ForensicOrderV1("ORD-UP", 1m, DateTimeOffset.UtcNow);
        typedCtx.Message = upcastOverride;
        typedCtx.HasOverriddenMessage.Should().BeTrue();
        typedCtx.Message.Should().BeSameAs(upcastOverride);

        typedCtx.Reset();
        typedCtx.Initialize(TransportMessageMetadata.Create("q-dlq"), spFuncDlq, CancellationToken.None);
        typedCtx.Value = 99;
        typedCtx.HasOverriddenMessage.Should().BeFalse("Reset() must clear _hasOverriddenMessage");
        typedCtx.Message.Should().Be(99);
    }

    [Fact]
    public async Task CoreMutantKillers_PublisherTracingBatchMetricsConsumerFallbackDedupOwnerAndHealthChecks_Verified()
    {
        // 1) ActivityListener + MeterListener capturing MessagePublisher spans & counters for PublishAsync, SendAsync, IBatchMessageTransport, and sequential partial batch
        var activities = new ConcurrentBag<Activity>();
        using var activityListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "EricksonLopez.Messaging",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => activities.Add(a)
        };
        ActivitySource.AddActivityListener(activityListener);

        long pubSuccessMetric = 0;
        long pubFailMetric = 0;
        long dlqMetric = 0;
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (inst, l) =>
        {
            if (inst.Meter.Name == "EricksonLopez.Messaging") l.EnableMeasurementEvents(inst);
        };
        meterListener.SetMeasurementEventCallback<long>((inst, val, _, _) =>
        {
            if (inst.Name == "messaging.publish.messages") Interlocked.Add(ref pubSuccessMetric, val);
            else if (inst.Name == "messaging.publish.failed.messages") Interlocked.Add(ref pubFailMetric, val);
            else if (inst.Name == "messaging.dead_letter.messages") Interlocked.Add(ref dlqMetric, val);
        });
        meterListener.Start();

        var serializer = new NativeAotJsonSerializer(ForensicModuleAJsonContext.Default);
        var capturedBatchMetas = new List<TransportMessageMetadata>();
        var batchTransport = Substitute.For<IMessageTransport, IBatchMessageTransport>();
        batchTransport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Do<TransportMessageMetadata>(m => capturedBatchMetas.Add(m)), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        ((IBatchMessageTransport)batchTransport).PublishBatchRawAsync(
            Arg.Any<string>(),
            Arg.Do<IReadOnlyList<(ReadOnlyMemory<byte> Payload, TransportMessageMetadata Metadata)>>(b => capturedBatchMetas.AddRange(b.Select(x => x.Metadata))),
            Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));

        var batchPub = new MessagePublisher(batchTransport, serializer);
        (await batchPub.PublishAsync(new ForensicOrderV1("O1", 10m, DateTimeOffset.UtcNow), new MessagePublishOptions { SchemaVersion = 4 })).IsSuccess.Should().BeTrue();
        capturedBatchMetas[0].SchemaVersion.Should().Be(4);
        (await batchPub.SendAsync(new ForensicOrderV1("O2", 20m, DateTimeOffset.UtcNow), "q-send", new MessageSendOptions { SchemaVersion = 5 })).IsSuccess.Should().BeTrue();
        capturedBatchMetas[1].SchemaVersion.Should().Be(5);

        capturedBatchMetas.Clear();
        (await batchPub.PublishBatchAsync(
            [new ForensicOrderV1("B1", 1m, DateTimeOffset.UtcNow), new ForensicOrderV1("B2", 2m, DateTimeOffset.UtcNow)],
            new MessagePublishOptions { MessageId = "fixed-batch", SchemaVersion = 3 })).IsSuccess.Should().BeTrue();
        capturedBatchMetas[0].MessageId.Should().Be("fixed-batch");
        capturedBatchMetas[1].MessageId.Should().Be("fixed-batch-1");
        capturedBatchMetas[0].SchemaVersion.Should().Be(3);

        ((IBatchMessageTransport)batchTransport).PublishBatchRawAsync(Arg.Any<string>(), Arg.Any<IReadOnlyList<(ReadOnlyMemory<byte>, TransportMessageMetadata)>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Batch.Fail", "SecretAccessKey=LeakBatch"))));
        var batchFailRes = await batchPub.PublishBatchAsync([new ForensicOrderV1("BF", 1m, DateTimeOffset.UtcNow)]);
        batchFailRes.IsFailure.Should().BeTrue();

        activities.Should().Contain(a => a.OperationName.EndsWith(" publish", StringComparison.Ordinal));
        activities.Should().Contain(a => a.OperationName.EndsWith(" send", StringComparison.Ordinal));
        Volatile.Read(ref pubSuccessMetric).Should().BeGreaterThanOrEqualTo(4);
        Volatile.Read(ref pubFailMetric).Should().BeGreaterThanOrEqualTo(1);

        // 2) MessageConsumer NonRetryableFailureAckResult, DLQ counter, empty wire MessageType metric normalization, and Dispose() / DisposeAsync() rejection
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? consumerCb = null;
        var cTransport = Substitute.For<IMessageTransport>();
        cTransport.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(c => consumerCb = c), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        var cDisp = Substitute.For<IMessageDispatcher, IKnownMessageTypeRegistry>();
        ((IKnownMessageTypeRegistry)cDisp).IsKnownMessageType("known.v1").Returns(true);
        cDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Validation("Val.Bad", "Invalid field"))));

        var okDlq = Substitute.For<IDeadLetterQueue>();
        okDlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        using var spWithDlq = new ServiceCollection().AddSingleton(okDlq).BuildServiceProvider();
        await using (var dlqConsumer = new MessageConsumer(cTransport, cDisp, spWithDlq.GetRequiredService<IServiceScopeFactory>(), ["q1"]))
        {
            await dlqConsumer.StartAsync();
            var ack = await consumerCb!(ReadOnlyMemory<byte>.Empty, new TransportMessageMetadata("m1", "   ", DateTimeOffset.UtcNow, "c1"), CancellationToken.None);
            ack.Should().Be(TransportAckResult.Ack);
            Volatile.Read(ref dlqMetric).Should().BeGreaterThanOrEqualTo(1);
        }
        // After DisposeAsync, deliveries must immediately return NackRequeue
        (await consumerCb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("known.v1"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);

        using var spNoDlq = new ServiceCollection().BuildServiceProvider();
        using (var nonRetryConsumer = new MessageConsumer(
            cTransport,
            cDisp,
            spNoDlq.GetRequiredService<IServiceScopeFactory>(),
            subscribedDestinations: ["q2"],
            options: Microsoft.Extensions.Options.Options.Create(new MessageConsumerOptions
            {
                NonRetryableFailureAckResult = TransportAckResult.DeadLetter,
                UnhandledFailureAckResult = TransportAckResult.NackRequeue
            })))
        {
            await nonRetryConsumer.StartAsync();
            // Validation error -> NonRetryableFailureAckResult (DeadLetter)
            (await consumerCb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("known.v1"), CancellationToken.None)).Should().Be(TransportAckResult.DeadLetter);
            // Transient Failure error -> UnhandledFailureAckResult (NackRequeue)
            cDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
                .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Infra.Down", "DB timeout"))));
            (await consumerCb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("known.v1"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);
        }
        // After synchronous Dispose(), deliveries must immediately return NackRequeue
        (await consumerCb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("known.v1"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);

        // 3) InMemoryMessageDeduplicationStore owner-token isolation, cancellation guards, post-dispose guards, and Dispose clearing all collections
        var dedupStore = new InMemoryMessageDeduplicationStore(maxCapacity: 4, timeProvider: TimeProvider.System);
        dedupStore.MaxCapacity.Should().Be(4);
        var canceled = new CancellationToken(canceled: true);
        await ((Func<Task>)(async () => await dedupStore.TryAcquireAsync("m1", TimeSpan.FromMinutes(1), canceled))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await dedupStore.TryAcquireClaimAsync("m1", "t1", "h1", TimeSpan.FromMinutes(1), canceled))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await dedupStore.TryAcquireClaimAsync("  ", "t1", "h1", TimeSpan.FromMinutes(1)))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await dedupStore.CompleteClaimAsync("  ", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await dedupStore.ReleaseClaimAsync("  ", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();

        var realClaim = await dedupStore.TryAcquireClaimAsync("m-owner", "t1", "h1", TimeSpan.FromMinutes(5));
        realClaim.Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        var wrongOwnerClaim = new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, Guid.NewGuid(), 1);
        await dedupStore.CompleteClaimAsync("m-owner", "t1", "h1", wrongOwnerClaim);
        // Wrong owner must NOT have marked it completed (still InFlightConflict!)
        (await dedupStore.TryAcquireClaimAsync("m-owner", "t1", "h1", TimeSpan.FromMinutes(5))).Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);
        await dedupStore.ReleaseClaimAsync("m-owner", "t1", "h1", wrongOwnerClaim);
        // Wrong owner must NOT have released it!
        dedupStore.Count.Should().Be(1);
        // Real owner completes it -> CompletedDuplicate!
        await dedupStore.CompleteClaimAsync("m-owner", "t1", "h1", realClaim);
        (await dedupStore.TryAcquireClaimAsync("m-owner", "t1", "h1", TimeSpan.FromMinutes(5))).Outcome.Should().Be(DeduplicationClaimOutcome.CompletedDuplicate);

        dedupStore.Dispose();
        dedupStore.Count.Should().Be(0);
        dedupStore.CleanupExpiredEntries(null);
        await dedupStore.CompleteClaimAsync("m-owner", "t1", "h1", realClaim);
        await dedupStore.ReleaseClaimAsync("m-owner", "t1", "h1", realClaim);
        await ((Func<Task>)(async () => await dedupStore.TryAcquireClaimAsync("m-after", "t1", "h1", TimeSpan.FromMinutes(1)))).Should().ThrowAsync<ObjectDisposedException>();
        dedupStore.Dispose();

        // 4) InMemoryMessageTransport readiness descriptions & ReservedMessageHeaders stripping
        var memTrans = new EricksonLopez.Messaging.Transport.InMemory.InMemoryMessageTransport();
        var memReady = await memTrans.CheckReadinessAsync();
        memReady.Status.Should().Be(Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus.Healthy);
        memReady.Description.Should().NotBeNullOrWhiteSpace();
        memTrans.Dispose();
        var memDisposed = await memTrans.CheckReadinessAsync();
        memDisposed.Status.Should().Be(Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus.Unhealthy);
        memDisposed.Description.Should().NotBeNullOrWhiteSpace();
    }

    private sealed class MutableAdvanceTimeProvider(DateTimeOffset initial) : TimeProvider
    {
        private DateTimeOffset _now = initial;
        public void Advance(TimeSpan delta) => _now = _now.Add(delta);
        public override DateTimeOffset GetUtcNow() => _now;
        public override long GetTimestamp() => _now.UtcTicks;
        public override long TimestampFrequency => TimeSpan.TicksPerSecond;
    }

    private sealed class ListLogger<T> : ILogger<T>
    {
        public List<(LogLevel Level, string Message)> Entries { get; } = [];
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Entries.Add((logLevel, formatter(state, exception)));
    }

    private sealed class StockStructV1Handler(ConcurrentBag<ForensicStockStructV1> received) : IMessageHandler<ForensicStockStructV1>
    {
        public ValueTask<Result> HandleAsync(ForensicStockStructV1 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            received.Add(message);
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class NullifyContextMessageMiddleware : IMessageMiddleware
    {
        public ValueTask<Result> InvokeAsync(MessageContext context, MessageExecutionDelegate next, CancellationToken cancellationToken = default)
        {
            context.Message = null;
            return next(context, cancellationToken);
        }
    }

    private sealed class MutatingFirstOrderHandler(ConcurrentQueue<string> log) : IMessageHandler<ForensicOrderV2>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV2 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            log.Enqueue($"H1:{message.OrderId}");
            context.Message = message with { OrderId = "CORRUPTED-BY-H1" };
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class VerifyingSecondOrderHandler(ConcurrentQueue<string> log) : IMessageHandler<ForensicOrderV2>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV2 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            log.Enqueue($"H2:{message.OrderId}");
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task CoreRemainingSurvivors_DispatcherConsumerSerializerHealthAndBreaker_Verified()
    {
        // 1) MessagingDiagnostics.CreateMessageTypeTags & SecretRedactor patterns
        var unknownTag = MessagingDiagnostics.CreateMessageTypeTags("   ");
        unknownTag.First().Value.Should().Be(MessagingDiagnostics.UnknownMessageTypeTag);
        var knownTag = MessagingDiagnostics.CreateMessageTypeTags("orders.v1");
        knownTag.First().Value.Should().Be("orders.v1");
        MessagingDiagnostics.MessagesPublishFailed.Name.Should().Be("messaging.publish.failed.messages");
        MessagingDiagnostics.MessagesPublishFailed.Unit.Should().Be("messages");
        MessagingDiagnostics.MessagesDeadLettered.Name.Should().Be("messaging.dead_letter.messages");
        MessagingDiagnostics.MessagesDeadLettered.Unit.Should().Be("messages");
        SecretRedactor.Sanitize("amqp://admin:SuperSecret@broker:5672/vhost").Should().Contain("amqp://admin:[REDACTED]@broker:5672/vhost");
        SecretRedactor.Sanitize("SharedAccessKey=MyKey123;EntityPath=q1").Should().Contain("SharedAccessKey=[REDACTED];EntityPath=q1");

        // 2) NativeAotJsonSerializer constructors, MaxDepth, Converters, TypeInfoResolver, BOM length==3, and IBufferWriter
        var serNullResolver = new NativeAotJsonSerializer((IJsonTypeInfoResolver)null!);
        serNullResolver.ContentType.Should().Be("application/json");
        var serNullBoth = new NativeAotJsonSerializer((IJsonTypeInfoResolver?)null, (IOptions<JsonSerializerOptions>?)null);
        serNullBoth.ContentType.Should().Be("application/json");

        var serWithOptResolver = new NativeAotJsonSerializer(
            new IJsonTypeInfoResolver[] { null!, ForensicModuleAJsonContext.Default, ForensicModuleAJsonContext.Default },
            Options.Create(new JsonSerializerOptions { TypeInfoResolver = ForensicModuleBJsonContext.Default, MaxDepth = 5 }));
        var bufWriter = new ArrayBufferWriter<byte>();
        serWithOptResolver.Serialize(new ForensicOrderV1("BW-1", 5m, DateTimeOffset.UtcNow), bufWriter);
        bufWriter.WrittenCount.Should().BeGreaterThan(10);
        serWithOptResolver.Deserialize<ForensicOrderV1>(bufWriter.WrittenMemory).OrderId.Should().Be("BW-1");

        // Exact 3-byte UTF-8 BOM only -> empty after stripping -> throws InvalidOperationException
        ((Action)(() => serWithOptResolver.Deserialize<ForensicOrderV1>(new byte[] { 0xEF, 0xBB, 0xBF })))
            .Should().Throw<InvalidOperationException>()
            .WithMessage("Cannot deserialize empty byte buffer.");

        // MaxDepth = 5 rejects 7-level nested JSON; default MaxDepth (0 -> 64) accepts 7-level and rejects 70-level
        string nested7 = "{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":{\"a\":1}}}}}}}";
        string nested70 = string.Concat(Enumerable.Repeat("{\"a\":", 70)) + "1" + new string('}', 70);
        ((Action)(() => serWithOptResolver.Deserialize<ForensicOrderV1>(Encoding.UTF8.GetBytes(nested7)))).Should().Throw<JsonException>();
        var serDefaultDepth = new NativeAotJsonSerializer(
            new IJsonTypeInfoResolver[] { ForensicModuleAJsonContext.Default },
            Options.Create(new JsonSerializerOptions { Converters = { new JsonStringEnumConverter() }, MaxDepth = 0 }));
        ((Action)(() => serDefaultDepth.Deserialize<ForensicOrderV1>(Encoding.UTF8.GetBytes(nested70)))).Should().Throw<JsonException>();

        // 3) MessagePublisher span status, sequential partial batch failure metrics, and serialization error metrics
        var stoppedSpans = new List<Activity>();
        using var spanListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "EricksonLopez.Messaging",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => stoppedSpans.Add(a)
        };
        ActivitySource.AddActivityListener(spanListener);

        long pubOk = 0, pubErr = 0;
        var rxTags = new List<string>();
        using var mListener = new MeterListener();
        mListener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == "EricksonLopez.Messaging") l.EnableMeasurementEvents(inst); };
        mListener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
        {
            if (inst.Name == "messaging.publish.messages") Interlocked.Add(ref pubOk, val);
            else if (inst.Name == "messaging.publish.failed.messages") Interlocked.Add(ref pubErr, val);
            else if (inst.Name == "messaging.receive.messages")
            {
                foreach (var kv in tags)
                {
                    if (kv.Key == "messaging.message.type" && kv.Value is string s) rxTags.Add(s);
                }
            }
        });
        mListener.Start();

        var seqTransport = Substitute.For<IMessageTransport>();
        int seqCall = 0;
        seqTransport.PublishRawAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                int idx = Interlocked.Increment(ref seqCall);
                return ValueTask.FromResult(idx == 1
                    ? Result.Success()
                    : Result.Failure(Error.Failure("Seq.Fail", "Password=SeqLeak")));
            });
        var seqPub = new MessagePublisher(seqTransport, serWithOptResolver);
        long beforeOk = Volatile.Read(ref pubOk), beforeErr = Volatile.Read(ref pubErr);
        var partialRes = await seqPub.PublishBatchAsync(
        [
            new ForensicOrderV1("S1", 1m, DateTimeOffset.UtcNow),
            new ForensicOrderV1("S2", 2m, DateTimeOffset.UtcNow),
            new ForensicOrderV1("S3", 3m, DateTimeOffset.UtcNow)
        ]);
        partialRes.IsFailure.Should().BeTrue();
        partialRes.Error.Description.Should().Contain("[REDACTED]");
        (Volatile.Read(ref pubOk) - beforeOk).Should().Be(1);
        (Volatile.Read(ref pubErr) - beforeErr).Should().Be(2);
        var batchSpan = stoppedSpans.Last(a => a.OperationName.EndsWith(" publish_batch", StringComparison.Ordinal));
        batchSpan.Status.Should().Be(ActivityStatusCode.Error);
        batchSpan.StatusDescription.Should().Contain("Published 1 of 3");
        batchSpan.GetTagItem("messaging.batch.published_count").Should().Be(1);

        // SendAsync failure + serialization failure spans/counters
        var sendFailRes = await seqPub.SendAsync(new ForensicOrderV1("SF", 1m, DateTimeOffset.UtcNow), "q-fail");
        sendFailRes.IsFailure.Should().BeTrue();
        stoppedSpans.Last(a => a.OperationName == "q-fail send").Status.Should().Be(ActivityStatusCode.Error);

        var throwSer = Substitute.For<IMessageSerializer>();
        throwSer.Serialize(Arg.Any<ForensicOrderV1>()).Returns<ReadOnlyMemory<byte>>(_ => throw new InvalidOperationException("Password=SerSecret"));
        var errSerPub = new MessagePublisher(seqTransport, throwSer);
        (await errSerPub.SendAsync(new ForensicOrderV1("SE", 1m, DateTimeOffset.UtcNow), "q-ser-err")).IsFailure.Should().BeTrue();
        stoppedSpans.Last(a => a.OperationName == "q-ser-err send").Status.Should().Be(ActivityStatusCode.Error);
        (await errSerPub.PublishBatchAsync([new ForensicOrderV1("BE", 1m, DateTimeOffset.UtcNow)])).IsFailure.Should().BeTrue();

        // 4) MessageConsumer StartAsync failure rollback, duplicate upcaster destination dedup, metric tag normalization, and log assertions
        var consLogger = new ListLogger<MessageConsumer>();
        var failSubTrans = Substitute.For<IMessageTransport>();
        int subAttempt = 0;
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? capturedCb = null;
        failSubTrans.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(cb => capturedCb = cb), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>())
            .Returns(_ =>
            {
                int a = Interlocked.Increment(ref subAttempt);
                return ValueTask.FromResult(a == 1
                    ? Result.Failure(Error.Failure("Sub.Boom", "Password=SubPass"))
                    : Result.Success());
            });

        var mockDisp = Substitute.For<IMessageDispatcher, IKnownMessageTypeRegistry>();
        ((IKnownMessageTypeRegistry)mockDisp).IsKnownMessageType("forensic.order.v2").Returns(true);
        var upInvoker = Substitute.For<IMessageUpcasterInvoker>();
        upInvoker.SourceType.Returns(typeof(ForensicOrderV1)); // "forensic.order.v1" already in subscribedDestinations -> must not duplicate!
        var failDlq = Substitute.For<IDeadLetterQueue>();
        failDlq.ForwardRawToDeadLetterAsync(Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<DeadLetterReason>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Dlq.Down", "Password=DlqPass"))));
        using var spFailDlq = new ServiceCollection().AddSingleton(failDlq).BuildServiceProvider();

        using (var cons = new MessageConsumer(
            failSubTrans,
            mockDisp,
            spFailDlq.GetRequiredService<IServiceScopeFactory>(),
            subscribedDestinations: ["forensic.order.v1"],
            registrations: null,
            logger: consLogger,
            options: Options.Create(new MessageConsumerOptions()),
            upcasters: [upInvoker]))
        {
            var actStart = async () => await cons.StartAsync();
            (await actStart.Should().ThrowAsync<InvalidOperationException>())
                .Which.Message.Should().Contain("[Sub.Boom]").And.Contain("[REDACTED]");

            // _started was rolled back to 0 so retry succeeds and subscribes once (not twice for duplicate upcaster source!)
            await cons.StartAsync();
            subAttempt.Should().Be(2);

            rxTags.Clear();
            mockDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
                .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Messaging.CircuitBreaker.Open", "breaker open"))));
            (await capturedCb!(ReadOnlyMemory<byte>.Empty, new TransportMessageMetadata("m1", "   ", DateTimeOffset.UtcNow, "c1"), CancellationToken.None))
                .Should().Be(TransportAckResult.NackRequeue);
            (await capturedCb!(ReadOnlyMemory<byte>.Empty, new TransportMessageMetadata("m2", "unknown.attacker", DateTimeOffset.UtcNow, "c2"), CancellationToken.None))
                .Should().Be(TransportAckResult.NackRequeue);

            mockDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
                .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Handler.Err", "boom"))));
            (await capturedCb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("forensic.order.v2"), CancellationToken.None))
                .Should().Be(TransportAckResult.NackRequeue);

            rxTags.Should().Equal("_unknown", "_unknown", "forensic.order.v2");
            consLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("Messaging.CircuitBreaker.Open", StringComparison.Ordinal));
            consLogger.Entries.Should().Contain(e => e.Level == LogLevel.Error && e.Message.Contains("[Dlq.Down]", StringComparison.Ordinal) && e.Message.Contains("[REDACTED]", StringComparison.Ordinal));
        }

        // 5) DefaultMessageDispatcher: IsKnownMessageType, struct value-type dispatch, nullified context.Message, and multi-handler snapshot isolation
        var stockBag = new ConcurrentBag<ForensicStockStructV1>();
        var multiLog = new ConcurrentQueue<string>();
        var dispServices = new ServiceCollection();
        dispServices.AddMessaging(opts =>
        {
            opts.EnableMessageContextPooling(32);
            opts.AddUpcasting();
        });
        dispServices.AddSingleton(stockBag);
        dispServices.AddSingleton(multiLog);
        dispServices.AddSingleton<IMessageSerializer>(serWithOptResolver);
        dispServices.AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>();
        dispServices.AddMessageHandler<ForensicStockStructV1, StockStructV1Handler>();
        dispServices.AddMessageHandler<ForensicOrderV2, MutatingFirstOrderHandler>();
        dispServices.AddMessageHandler<ForensicOrderV2, VerifyingSecondOrderHandler>();
        using var dispSp = dispServices.BuildServiceProvider();
        var realDisp = (DefaultMessageDispatcher)dispSp.GetRequiredService<IMessageDispatcher>();

        realDisp.IsKnownMessageType(null).Should().BeFalse();
        realDisp.IsKnownMessageType(string.Empty).Should().BeFalse();
        realDisp.IsKnownMessageType("   ").Should().BeFalse();
        realDisp.IsKnownMessageType("forensic.order.v1").Should().BeTrue(); // only in _upcastRoutes
        realDisp.IsKnownMessageType("forensic.stock.struct.v1").Should().BeTrue(); // in _bindings
        realDisp.IsKnownMessageType("nope.v99").Should().BeFalse();

        var sku = Guid.CreateVersion7();
        var structPayload = serWithOptResolver.Serialize(new ForensicStockStructV1(sku, 9));
        (await realDisp.DispatchAsync("forensic.stock.struct.v1", structPayload, TransportMessageMetadata.Create("forensic.stock.struct.v1"), dispSp))
            .IsSuccess.Should().BeTrue();
        stockBag.Should().ContainSingle(s => s.SkuId == sku && s.Delta == 9);

        var v1Bytes = serWithOptResolver.Serialize(new ForensicOrderV1("ORD-SNAP", 44m, DateTimeOffset.UtcNow));
        (await realDisp.DispatchAsync("forensic.order.v1", v1Bytes, TransportMessageMetadata.Create("forensic.order.v1"), dispSp))
            .IsSuccess.Should().BeTrue();
        multiLog.ToArray().Should().Equal("H1:ORD-SNAP", "H2:ORD-SNAP");

        // Nullified context.Message before invoker -> UpcastingNotConfigured with 'null'
        var nullCtxDisp = new DefaultMessageDispatcher(serWithOptResolver, [new NullifyContextMessageMiddleware()]);
        nullCtxDisp.RegisterHandler<ForensicOrderV1, DummyOrderV1Handler>("forensic.order.v1");
        using var dummySp = new ServiceCollection().AddScoped<DummyOrderV1Handler>().BuildServiceProvider();
        var nullMsgRes = await nullCtxDisp.DispatchAsync("forensic.order.v1", v1Bytes, TransportMessageMetadata.Create("forensic.order.v1"), dummySp);
        nullMsgRes.IsFailure.Should().BeTrue();
        nullMsgRes.Error.Code.Should().Be("Messaging.UpcastingNotConfigured");
        nullMsgRes.Error.Description.Should().Contain("'null'");

        // 6) CircuitBreakerMiddleware Half-Open filtered domain error closes circuit + cancelled Half-Open probe releases probe lock
        var cbTime = new MutableAdvanceTimeProvider(new DateTimeOffset(2026, 12, 13, 10, 0, 0, TimeSpan.Zero));
        var cb = new CircuitBreakerMiddleware(
            new CircuitBreakerOptions
            {
                FailureThreshold = 1,
                BreakDuration = TimeSpan.FromSeconds(10),
                TimeProvider = cbTime,
                FailureFilter = err => err.Type != ErrorType.Validation
            });
        var cbCtx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1"), dummySp);
        (await cb.InvokeAsync(cbCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("Infra.Err", "down"))), CancellationToken.None)).IsFailure.Should().BeTrue();
        // Circuit is now Open -> advance past BreakDuration into HalfOpen
        cbTime.Advance(TimeSpan.FromSeconds(15));
        using var cancelProbeCts = new CancellationTokenSource();
        await ((Func<Task>)(async () => await cb.InvokeAsync(cbCtx, (_, _) =>
        {
            cancelProbeCts.Cancel();
            throw new OperationCanceledException(cancelProbeCts.Token);
        }, CancellationToken.None))).Should().ThrowAsync<OperationCanceledException>();
        // Wait: above had !cancellationToken.IsCancellationRequested so it recorded failure -> advance 15s again and cancel caller token directly during probe!
        cbTime.Advance(TimeSpan.FromSeconds(15));
        using var callerProbeCts = new CancellationTokenSource();
        await ((Func<Task>)(async () => await cb.InvokeAsync(cbCtx, (_, _) =>
        {
            callerProbeCts.Cancel();
            throw new OperationCanceledException(callerProbeCts.Token);
        }, callerProbeCts.Token))).Should().ThrowAsync<OperationCanceledException>();
        // _halfOpenProbeInFlight MUST have been cleared in finally, AND non-filtered Validation error on HalfOpen probe MUST close the circuit!
        var validationProbeRes = await cb.InvokeAsync(cbCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Validation("Val.Domain", "bad input"))), CancellationToken.None);
        validationProbeRes.Error.Code.Should().Be("Val.Domain");
        // Circuit is now Closed!
        (await cb.InvokeAsync(cbCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();

        // 7) HealthCheck extensions null guards & Auto tag detection ("ready" vs "readiness" vs "live"), plus AddRetry replacing index-0 type-based RetryMiddleware
        ((Action)(() => ((IServiceCollection)null!).AddMessagingHealthCheck(_ => { }))).Should().Throw<ArgumentNullException>();
        ((Action)(() => ((IServiceCollection)null!).AddMessagingLivenessCheck())).Should().Throw<ArgumentNullException>();
        ((Action)(() => ((IServiceCollection)null!).AddMessagingReadinessCheck())).Should().Throw<ArgumentNullException>();

        var retryServices = new ServiceCollection();
        retryServices.AddSingleton<IMessageMiddleware, RetryMiddleware>(); // index 0 type-based registration!
        retryServices.AddMessaging(o => o.AddRetry(r => r.MaxRetries = 2));
        retryServices.Count(d => d.ServiceType == typeof(IMessageMiddleware) && (d.ImplementationType == typeof(RetryMiddleware) || d.ImplementationInstance is RetryMiddleware))
            .Should().Be(1);

        var hcServices = new ServiceCollection();
        var downTrans = Substitute.For<IMessageTransport, ITransportReadinessCheck>();
        ((ITransportReadinessCheck)downTrans).CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("broker offline")));
        hcServices.AddSingleton(downTrans);
        hcServices.AddSingleton(Substitute.For<IMessagePublisher>());
        hcServices.AddMessagingHealthCheck();
        using var hcSp = hcServices.BuildServiceProvider();
        var autoHc = hcSp.GetRequiredService<IHealthCheck>();

        var liveRes = await autoHc.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("m", autoHc, null, ["live"]) });
        liveRes.Status.Should().Be(HealthStatus.Healthy);
        var readyRes1 = await autoHc.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("m", autoHc, null, ["ready"]) });
        readyRes1.Status.Should().Be(HealthStatus.Unhealthy);
        var readyRes2 = await autoHc.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("m", autoHc, null, ["readiness"]) });
        readyRes2.Status.Should().Be(HealthStatus.Unhealthy);

        // 8) InMemoryMessageDeduplicationStore custom TimeProvider exact-expiry boundary, LRU eviction, Legacy ReleaseAsync, and MessageDeduplicationMiddleware logs/guards
        ((Action)(() => _ = new MessageDeduplicationMiddleware(null!))).Should().Throw<ArgumentNullException>();
        var dedupTime = new MutableAdvanceTimeProvider(new DateTimeOffset(2026, 12, 13, 12, 0, 0, TimeSpan.Zero));
        using var cap2Store = new InMemoryMessageDeduplicationStore(maxCapacity: 2, timeProvider: dedupTime);
        (await cap2Store.TryAcquireClaimAsync("k1", "t1", "h1", TimeSpan.FromSeconds(30))).Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        dedupTime.Advance(TimeSpan.FromSeconds(30)); // exact expiry == now -> must allow re-acquire!
        (await cap2Store.TryAcquireClaimAsync("k1", "t1", "h1", TimeSpan.FromSeconds(30))).Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        (await cap2Store.TryAcquireClaimAsync("k2", "t1", "forensic.order.v1", TimeSpan.FromSeconds(30))).Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        (await cap2Store.TryAcquireClaimAsync("k3", "t1", "h1", TimeSpan.FromSeconds(30))).Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        cap2Store.Count.Should().Be(2);
        await cap2Store.ReleaseAsync("k3");

        var k2Claim = await cap2Store.TryAcquireClaimAsync("k2-inflight", "t1", "forensic.order.v1", TimeSpan.FromSeconds(30));
        var dedupLogger = new ListLogger<MessageDeduplicationMiddleware>();
        var dedupMw = new MessageDeduplicationMiddleware(cap2Store, Options.Create(new MessageDeduplicationOptions { RejectInFlightDuplicates = true }), dedupLogger);
        var dupCtx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1", null, null, null, "t1", null, 1, null, "k2-inflight"), dummySp);
        var inFlightConflictRes = await dedupMw.InvokeAsync(dupCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        inFlightConflictRes.Error.Code.Should().Be("Messaging.Deduplication.InFlightConflict");
        await cap2Store.CompleteClaimAsync("k2-inflight", "t1", "forensic.order.v1", k2Claim);
        (await dedupMw.InvokeAsync(dupCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();
        dedupLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("In-flight duplicate", StringComparison.Ordinal));
        dedupLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("Duplicate message", StringComparison.Ordinal));

        var legacyDupStore = Substitute.For<IMessageDeduplicationStore>();
        legacyDupStore.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>()).Returns(ValueTask.FromResult(false));
        var legacyDedupLogger = new ListLogger<MessageDeduplicationMiddleware>();
        var legacyDedupMw = new MessageDeduplicationMiddleware(legacyDupStore, Options.Create(new MessageDeduplicationOptions()), legacyDedupLogger);
        (await legacyDedupMw.InvokeAsync(dupCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();
        legacyDedupLogger.Entries.Should().Contain(e => e.Level == LogLevel.Information && e.Message.Contains("Duplicate message", StringComparison.Ordinal));
    }

    [Fact]
    public async Task CoreContracts_EdgeCaseBranches_SatisfyAllInvariants()
    {
        // 1) MessagingDiagnostics exact instrument descriptions & deduplicated metric
        MessagingDiagnostics.MessagesPublishFailed.Description.Should().Be("Total count of failed message publish attempts.");
        MessagingDiagnostics.MessagesDeadLettered.Description.Should().Be("Total count of messages forwarded to a dead-letter queue.");

        long dedupCount = 0;
        using var mListener = new MeterListener();
        mListener.InstrumentPublished = (inst, l) => { if (inst.Meter.Name == "EricksonLopez.Messaging") l.EnableMeasurementEvents(inst); };
        mListener.SetMeasurementEventCallback<long>((inst, val, _, _) =>
        {
            if (inst.Name == "messaging.deduplicated.messages") Interlocked.Add(ref dedupCount, val);
        });
        mListener.Start();

        // 2) MessageDeduplicationMiddleware null/cancellation guards & lifecycle deduplicated metric increment
        using var simpleSp = new ServiceCollection().BuildServiceProvider();
        using var dStore = new InMemoryMessageDeduplicationStore();
        var dMw = new MessageDeduplicationMiddleware(dStore, Options.Create(new MessageDeduplicationOptions()));
        var dCtx = new MessageContext(TransportMessageMetadata.Create("forensic.order.v1", null, null, null, "t1", null, 1, null, "dup-metric-1"), simpleSp);
        await ((Func<Task>)(async () => await dMw.InvokeAsync(null!, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await dMw.InvokeAsync(dCtx, null!, CancellationToken.None))).Should().ThrowAsync<ArgumentNullException>();
        await ((Func<Task>)(async () => await dMw.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), new CancellationToken(canceled: true)))).Should().ThrowAsync<OperationCanceledException>();

        long beforeDedup = Volatile.Read(ref dedupCount);
        (await dMw.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();
        (await dMw.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();
        (Volatile.Read(ref dedupCount) - beforeDedup).Should().BeGreaterThanOrEqualTo(1);

        // 3) MessagingServiceCollectionExtensions null guards & IBatchMessageTransport / IDeferableMessageTransport DI resolution, plus MessagingOptionsBuilder L61
        ((Action)(() => ((IServiceCollection)null!).AddMessageHandler<ForensicOrderV1, DummyOrderV1Handler>())).Should().Throw<ArgumentNullException>();
        ((Action)(() => ((IServiceCollection)null!).AddMessageUpcaster<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>())).Should().Throw<ArgumentNullException>();

        var diServices = new ServiceCollection();
        diServices.AddSingleton<string>("keep-non-middleware-singleton");
        diServices.AddSingleton<IMessageMiddleware, RetryMiddleware>();
        diServices.AddMessaging(o => o.AddRetry());
        diServices.Should().Contain(d => d.ServiceType == typeof(string));
        using var diSp = diServices.BuildServiceProvider();
        var inMem = diSp.GetRequiredService<InMemoryMessageTransport>();
        diSp.GetRequiredService<IBatchMessageTransport>().Should().BeSameAs(inMem);
        diSp.GetRequiredService<IDeferableMessageTransport>().Should().BeSameAs(inMem);

        // 4) NativeAotJsonSerializer camelCase default with AddOptions() empty JsonSerializerOptions, MaxDepth == 64 reflection check, TypeInfoResolver option, and IBufferWriter null guards
        var camelSer = new NativeAotJsonSerializer([ForensicModuleAJsonContext.Default], Options.Create(new JsonSerializerOptions()));
        var camelBytes = camelSer.Serialize(new ForensicOrderV1("ORD-CAMEL", 12m, DateTimeOffset.UtcNow));
        Encoding.UTF8.GetString(camelBytes.Span).Should().Contain("\"orderId\":\"ORD-CAMEL\"");
        var internalOpts = (JsonSerializerOptions)typeof(NativeAotJsonSerializer).GetField("_options", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(camelSer)!;
        internalOpts.MaxDepth.Should().Be(64);

        var optOnlyB = new NativeAotJsonSerializer((IEnumerable<IJsonTypeInfoResolver>?)null, Options.Create(new JsonSerializerOptions { TypeInfoResolver = ForensicModuleBJsonContext.Default }));
        var emailBytes = optOnlyB.Serialize(new NonCriticalEmailMessage("user@acme.test"));
        optOnlyB.Deserialize<NonCriticalEmailMessage>(emailBytes).Recipient.Should().Be("user@acme.test");

        var writer = new ArrayBufferWriter<byte>();
        ((Action)(() => camelSer.Serialize<ForensicOrderV1>(null!, writer))).Should().Throw<ArgumentNullException>();
        ((Action)(() => camelSer.Serialize(new ForensicOrderV1("X", 1m, DateTimeOffset.UtcNow), null!))).Should().Throw<ArgumentNullException>();

        // 5) MessagePublisher exact Activity.Status checks across Publish fail, Send ok, Batch ok, Batch fail
        var spans = new List<Activity>();
        using var actL = new ActivityListener
        {
            ShouldListenTo = s => s.Name == "EricksonLopez.Messaging",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = a => spans.Add(a)
        };
        ActivitySource.AddActivityListener(actL);

        var mockBatchT = Substitute.For<IMessageTransport, IBatchMessageTransport>();
        mockBatchT.PublishRawAsync("pub-fail-dest", Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("P.Fail", "Password=PLeak"))));
        mockBatchT.PublishRawAsync("send-ok-dest", Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        var pub = new MessagePublisher(mockBatchT, camelSer);
        (await pub.PublishAsync(new ForensicOrderV1("P1", 1m, DateTimeOffset.UtcNow), new MessagePublishOptions { Destination = "pub-fail-dest" })).IsFailure.Should().BeTrue();
        spans.Last(s => s.OperationName == "pub-fail-dest publish").Status.Should().Be(ActivityStatusCode.Error);

        (await pub.SendAsync(new ForensicOrderV1("S1", 1m, DateTimeOffset.UtcNow), "send-ok-dest")).IsSuccess.Should().BeTrue();
        spans.Last(s => s.OperationName == "send-ok-dest send").Status.Should().Be(ActivityStatusCode.Ok);

        ((IBatchMessageTransport)mockBatchT).PublishBatchRawAsync("batch-ok-dest", Arg.Any<IReadOnlyList<(ReadOnlyMemory<byte>, TransportMessageMetadata)>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        (await pub.SendBatchAsync([new ForensicOrderV1("B1", 1m, DateTimeOffset.UtcNow)], "batch-ok-dest")).IsSuccess.Should().BeTrue();
        spans.Last(s => s.OperationName == "batch-ok-dest send_batch").Status.Should().Be(ActivityStatusCode.Ok);

        ((IBatchMessageTransport)mockBatchT).PublishBatchRawAsync("batch-fail-dest", Arg.Any<IReadOnlyList<(ReadOnlyMemory<byte>, TransportMessageMetadata)>>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("B.Fail", "err"))));
        (await pub.SendBatchAsync([new ForensicOrderV1("B2", 1m, DateTimeOffset.UtcNow)], "batch-fail-dest")).IsFailure.Should().BeTrue();
        spans.Last(s => s.OperationName == "batch-fail-dest send_batch").Status.Should().Be(ActivityStatusCode.Error);

        // 6) MessagingHealthCheck healthy descriptions ("ready to process" vs "ready to publish"), RequirePublisher=true default, and configured lambdas
        var hcNoPub = new MessagingHealthCheck(publisher: null, transport: inMem, consumer: null, options: null);
        (await hcNoPub.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("l", hcNoPub, null, ["live"]) }))
            .Status.Should().Be(HealthStatus.Degraded);

        var plainTrans = Substitute.For<IMessageTransport>();
        var hcFull = new MessagingHealthCheck(publisher: pub, transport: plainTrans, consumer: null, options: null);
        var autoComposite = await hcFull.CheckHealthAsync(new HealthCheckContext());
        autoComposite.Description.Should().Contain("ready to publish messages");
        var ready1 = await hcFull.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("r1", hcFull, null, ["ready"]) });
        ready1.Description.Should().Contain("ready to process messages");
        var ready2 = await hcFull.CheckHealthAsync(new HealthCheckContext { Registration = new HealthCheckRegistration("r2", hcFull, null, ["readiness"]) });
        ready2.Description.Should().Contain("ready to process messages");

        var extHcSvc = new ServiceCollection();
        extHcSvc.AddSingleton(plainTrans);
        extHcSvc.AddMessagingLivenessCheck(o => o.RequirePublisher = false);
        using var extLiveSp = extHcSvc.BuildServiceProvider();
        (await extLiveSp.GetRequiredService<IHealthCheck>().CheckHealthAsync(new HealthCheckContext())).Status.Should().Be(HealthStatus.Healthy);

        var extReadySvc = new ServiceCollection();
        extReadySvc.AddSingleton(plainTrans);
        extReadySvc.AddMessagingReadinessCheck(o => o.RequirePublisher = false);
        using var extReadySp = extReadySvc.BuildServiceProvider();
        (await extReadySp.GetRequiredService<IHealthCheck>().CheckHealthAsync(new HealthCheckContext())).Description.Should().Contain("ready to process messages");

        // 7) MessageConsumer InFlightConflict NackRequeue & fallbackAck NackRequeue vs DeadLetter warning log
        var cLog = new ListLogger<MessageConsumer>();
        Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>? cb = null;
        var cTrans = Substitute.For<IMessageTransport>();
        cTrans.SubscribeAsync(Arg.Any<string>(), Arg.Do<Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>>>(x => cb = x), Arg.Any<TransportSubscriptionOptions>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Success()));
        var cDisp = Substitute.For<IMessageDispatcher>();
        cDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(Result.Failure(Error.Conflict("Messaging.Deduplication.InFlightConflict", "in flight"))));

        using (var mc1 = new MessageConsumer(cTrans, cDisp, simpleSp.GetRequiredService<IServiceScopeFactory>(), ["q"], null, cLog, Options.Create(new MessageConsumerOptions { UnhandledFailureAckResult = TransportAckResult.DeadLetter })))
        {
            await mc1.StartAsync();
            (await cb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);
            cDisp.DispatchAsync(Arg.Any<string>(), Arg.Any<ReadOnlyMemory<byte>>(), Arg.Any<TransportMessageMetadata>(), Arg.Any<IServiceProvider>(), Arg.Any<CancellationToken>())
                .Returns(ValueTask.FromResult(Result.Failure(Error.Failure("Gen.Fail", "fail"))));
            (await cb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m"), CancellationToken.None)).Should().Be(TransportAckResult.DeadLetter);
            cLog.Entries.Should().NotContain(e => e.Message.Contains("UnhandledFailureAckResult=NackRequeue", StringComparison.Ordinal));
        }

        using (var mc2 = new MessageConsumer(cTrans, cDisp, simpleSp.GetRequiredService<IServiceScopeFactory>(), ["q"], null, cLog, Options.Create(new MessageConsumerOptions { UnhandledFailureAckResult = TransportAckResult.NackRequeue })))
        {
            await mc2.StartAsync();
            (await cb!(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m"), CancellationToken.None)).Should().Be(TransportAckResult.NackRequeue);
            cLog.Entries.Should().Contain(e => e.Message.Contains("UnhandledFailureAckResult=NackRequeue", StringComparison.Ordinal));
        }

        // 8) CircuitBreakerMiddleware Closed non-probe filtered error does NOT reset _consecutiveFailures, and HalfOpen probe filtered error transitions to Closed allowing 2 concurrent requests!
        var cbClock = new MutableAdvanceTimeProvider(new DateTimeOffset(2026, 12, 13, 14, 0, 0, TimeSpan.Zero));
        var breaker = new CircuitBreakerMiddleware(new CircuitBreakerOptions
        {
            FailureThreshold = 2,
            BreakDuration = TimeSpan.FromSeconds(10),
            TimeProvider = cbClock,
            FailureFilter = e => e.Type != ErrorType.Validation
        });
        (await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("I1", "down"))), CancellationToken.None)).IsFailure.Should().BeTrue();
        // Filtered validation error while Closed (!isProbe) must NOT reset _consecutiveFailures!
        (await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Validation("V1", "val"))), CancellationToken.None)).IsFailure.Should().BeTrue();
        // Second infra failure hits threshold 2 -> opens circuit!
        (await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("I2", "down"))), CancellationToken.None)).IsFailure.Should().BeTrue();
        (await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).Error.Code.Should().Be("Messaging.CircuitBreaker.Open");

        // Advance into HalfOpen and return filtered Validation error -> must transition HalfOpen -> Closed!
        cbClock.Advance(TimeSpan.FromSeconds(15));
        (await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Validation("V2", "val"))), CancellationToken.None)).Error.Code.Should().Be("V2");

        // Prove state is now Closed (NOT HalfOpen!) by running 2 overlapping concurrent calls
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var t1 = breaker.InvokeAsync(dCtx, async (_, _) => { entered.TrySetResult(); await gate.Task; return Result.Success(); }, CancellationToken.None).AsTask();
        await entered.Task;
        var t2Res = await breaker.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None);
        gate.TrySetResult();
        (await t1).IsSuccess.Should().BeTrue();
        t2Res.IsSuccess.Should().BeTrue();

        // 9) InMemoryMessageTransport header snapshot & InMemoryMessageProcessor maxDeliveryAttempts + custom header preservation
        using var localInMem = new InMemoryMessageTransport();
        TransportMessageMetadata? deliveredMeta = null;
        var deliveredTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await localInMem.SubscribeAsync("snap-q", (_, m, _) => { deliveredMeta = m; deliveredTcs.TrySetResult(); return ValueTask.FromResult(TransportAckResult.Ack); }, new TransportSubscriptionOptions());
        var callerHeaders = new Dictionary<string, string> { ["tenant-id"] = "spoof", ["x-custom"] = "orig" };
        await localInMem.PublishRawAsync("snap-q", ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m", headers: callerHeaders));
        callerHeaders["x-custom"] = "mutated-after-publish";
        await deliveredTcs.Task.WaitAsync(TimeSpan.FromSeconds(3));
        deliveredMeta!.Headers.Should().NotContainKey("tenant-id");
        deliveredMeta.Headers!["x-custom"].Should().Be("orig");

        var procLogger = new ListLogger<InMemoryMessageProcessor>();
        var ch = System.Threading.Channels.Channel.CreateUnbounded<InMemoryMessageTransport.InMemoryPacket>();
        var proc1 = new InMemoryMessageProcessor(procLogger, TimeProvider.System, maxDeliveryAttempts: 1);
        await proc1.ProcessMessageAsync(
            ch,
            (_, _, _) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            new InMemoryMessageTransport.InMemoryPacket(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m", headers: new Dictionary<string, string> { ["x-keep"] = "yes" })),
            CancellationToken.None);
        procLogger.Entries.Should().Contain(e => e.Level == LogLevel.Warning && e.Message.Contains("exceeded maximum delivery attempts", StringComparison.Ordinal));

        var proc2 = new InMemoryMessageProcessor(procLogger, TimeProvider.System, maxDeliveryAttempts: 3);
        await proc2.ProcessMessageAsync(
            ch,
            (_, _, _) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            new InMemoryMessageTransport.InMemoryPacket(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m", headers: new Dictionary<string, string> { ["x-keep"] = "yes" })),
            CancellationToken.None);
        ch.Reader.TryRead(out var requeuedPkt).Should().BeTrue();
        requeuedPkt.Metadata.Headers!["x-keep"].Should().Be("yes");
        requeuedPkt.Metadata.Headers["delivery-count"].Should().Be("2");

        // 10) Final 15 Core mutant killers: struct deserialization failure, pre-populated binding UpcastingNotConfigured, non-null wrong msg type name, 8-hop vs 9-hop upcaster chain, 2-step upcast cycle, composite health check exception, legacy dedup release on failure only, x-delivery-count fallback, and explicit options MaxDepth=64
        var badStructRes = await diSp.GetRequiredService<IMessageDispatcher>().DispatchAsync(
            "forensic.stock.struct.v1",
            Encoding.UTF8.GetBytes("{invalid-json"),
            TransportMessageMetadata.Create("forensic.stock.struct.v1"),
            diSp);
        // Register struct handler on a dedicated dispatcher to hit typedCreator catch block (L407-412)
        var structDisp = new DefaultMessageDispatcher(camelSer);
        structDisp.RegisterHandler<ForensicStockStructV1, StockStructV1Handler>("forensic.stock.struct.v1");
        var structDeserErr = await structDisp.DispatchAsync(
            "forensic.stock.struct.v1",
            Encoding.UTF8.GetBytes("{broken"),
            TransportMessageMetadata.Create("forensic.stock.struct.v1"),
            diSp);
        structDeserErr.Error.Code.Should().Be("Messaging.DeserializationFailed");
        structDeserErr.Error.Description.Should().Contain("Failed to deserialize payload for type 'forensic.stock.struct.v1'");

        // Wrong type without AddUpcasting() -> UpcastingNotConfigured with actual type name 'ForensicOrderV1' (not 'null')
        var noUpcastMwDisp = new DefaultMessageDispatcher(
            camelSer,
            middlewares: null,
            registrations: [new HandlerRegistration<ForensicOrderV2, VerifyingSecondOrderHandler>("forensic.order.v2")],
            contextPool: null,
            upcasters: [new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>()]);
        using var v2HandlerSp = new ServiceCollection()
            .AddSingleton(new ConcurrentQueue<string>())
            .AddScoped<VerifyingSecondOrderHandler>()
            .BuildServiceProvider();
        var missingMwRes = await noUpcastMwDisp.DispatchAsync(
            "forensic.order.v1",
            camelBytes,
            TransportMessageMetadata.Create("forensic.order.v1"),
            v2HandlerSp);
        missingMwRes.Error.Code.Should().Be("Messaging.UpcastingNotConfigured");
        missingMwRes.Error.Description.Should().Contain("'ForensicOrderV1'");

        // Pre-populated bindings dictionary constructor (ExecutionChain == null -> L93-97)
        var preBinding = new DefaultMessageDispatcher.HandlerBinding(
            typeof(ForensicOrderV2),
            typeof(VerifyingSecondOrderHandler),
            (_, _, _, _) => ValueTask.FromResult(Result.Success()));
        var prePopDisp = new DefaultMessageDispatcher(
            camelSer,
            middlewares: null,
            bindings: new Dictionary<string, IReadOnlyList<DefaultMessageDispatcher.HandlerBinding>>
            {
                ["forensic.order.v2"] = [preBinding]
            },
            registrations: null,
            upcasters: [new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>()],
            contextPool: null);
        var prePopErr = await prePopDisp.DispatchAsync("forensic.order.v1", camelBytes, TransportMessageMetadata.Create("forensic.order.v1"), v2HandlerSp);
        prePopErr.Error.Code.Should().Be("Messaging.UpcastingNotConfigured");
        prePopErr.Error.Description.Should().Contain("Call options.AddUpcasting()");

        // 2-step upcaster cycle without intermediate handlers (A -> B -> A) hitting L307-310, and 9-hop chain hitting MaxUpcastHops == 8 (L278, L284)
        var uAB = Substitute.For<IMessageUpcasterInvoker>();
        uAB.SourceType.Returns(typeof(ForensicOrderV1));
        uAB.TargetType.Returns(typeof(ForensicOrderV2));
        var uBC = Substitute.For<IMessageUpcasterInvoker>();
        uBC.SourceType.Returns(typeof(ForensicOrderV2));
        uBC.TargetType.Returns(typeof(ForensicOrderV3));
        var uCB = Substitute.For<IMessageUpcasterInvoker>();
        uCB.SourceType.Returns(typeof(ForensicOrderV3));
        uCB.TargetType.Returns(typeof(ForensicOrderV2)); // B <-> C cycle where initialSourceType is A!
        var cycleDisp = new DefaultMessageDispatcher(camelSer, null, null, null, [uAB, uBC, uCB]);
        var cycleRes = await cycleDisp.DispatchAsync("forensic.order.v1", camelBytes, TransportMessageMetadata.Create("forensic.order.v1"), v2HandlerSp);
        cycleRes.Error.Code.Should().Be("Messaging.UpcastCycleDetected");

        // Composite HealthCheck transport readiness exception (L135)
        var throwingReadyTrans = Substitute.For<IMessageTransport, ITransportReadinessCheck>();
        ((ITransportReadinessCheck)throwingReadyTrans).CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns<ValueTask<HealthCheckResult>>(_ => throw new InvalidOperationException("composite-probe-boom"));
        var hcThrow = new MessagingHealthCheck(pub, throwingReadyTrans, null, null);
        var throwHcRes = await hcThrow.CheckHealthAsync(new HealthCheckContext());
        throwHcRes.Status.Should().Be(HealthStatus.Unhealthy);
        throwHcRes.Description.Should().Contain("Transport readiness check threw an exception: composite-probe-boom");

        // Legacy deduplication store releases ONLY on failure, NOT on success (L92)
        var legStore2 = Substitute.For<IMessageDeduplicationStore>();
        legStore2.TryAcquireAsync(Arg.Any<string>(), Arg.Any<TimeSpan>(), Arg.Any<CancellationToken>()).Returns(ValueTask.FromResult(true));
        var legMw2 = new MessageDeduplicationMiddleware(legStore2, Options.Create(new MessageDeduplicationOptions()));
        (await legMw2.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Success()), CancellationToken.None)).IsSuccess.Should().BeTrue();
        await legStore2.DidNotReceive().ReleaseAsync(Arg.Any<string>(), Arg.Any<CancellationToken>());
        (await legMw2.InvokeAsync(dCtx, (_, _) => ValueTask.FromResult(Result.Failure(Error.Failure("H.Err", "fail"))), CancellationToken.None)).IsFailure.Should().BeTrue();
        await legStore2.Received(1).ReleaseAsync("dup-metric-1", Arg.Any<CancellationToken>());

        // InMemoryMessageProcessor x-delivery-count fallback (L52)
        await proc2.ProcessMessageAsync(
            ch,
            (_, _, _) => ValueTask.FromResult(TransportAckResult.NackRequeue),
            new InMemoryMessageTransport.InMemoryPacket(ReadOnlyMemory<byte>.Empty, TransportMessageMetadata.Create("m", headers: new Dictionary<string, string> { ["x-delivery-count"] = "2" })),
            CancellationToken.None);
        ch.Reader.TryRead(out var xCountPkt).Should().BeTrue();
        xCountPkt.Metadata.Headers!["delivery-count"].Should().Be("3");

        // Explicit JsonSerializerOptions with MaxDepth == 0 gets clamped to DefaultMaxDepth (64) on L96
        var explicitKebabSer = new NativeAotJsonSerializer(new JsonSerializerOptions { PropertyNamingPolicy = JsonNamingPolicy.KebabCaseLower });
        var kebabOpts = (JsonSerializerOptions)typeof(NativeAotJsonSerializer).GetField("_options", BindingFlags.NonPublic | BindingFlags.Instance)!.GetValue(explicitKebabSer)!;
        kebabOpts.MaxDepth.Should().Be(64);

        // 11) Extra 10 Core mutant killers (Core was 94.74%, needing only 3 kills to pass >= 95.00%):
        //     a) V1->V2->V3 chain where BOTH V2 and V3 have handlers -> must continue past V2 to terminal V3 handler (kills DefaultMessageDispatcher L296, L299, L302)!
        var chainLog = new ConcurrentQueue<string>();
        using var chainSp = new ServiceCollection()
            .AddSingleton(chainLog)
            .AddScoped<VerifyingSecondOrderHandler>()
            .AddScoped<TerminalV3OrderHandler>()
            .AddScoped<DummyOrderV1Handler>()
            .BuildServiceProvider();
        var chainDisp = new DefaultMessageDispatcher(
            camelSer,
            middlewares: [new MessageUpcastingMiddleware([
                new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>(),
                new MessageUpcasterInvoker<ForensicOrderV2, ForensicOrderV3, OrderV2ToV3Upcaster>()
            ])],
            bindings: null,
            registrations: [
                new HandlerRegistration<ForensicOrderV2, VerifyingSecondOrderHandler>("forensic.order.v2"),
                new HandlerRegistration<ForensicOrderV3, TerminalV3OrderHandler>("forensic.order.v3")
            ],
            upcasters: [
                new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>(),
                new MessageUpcasterInvoker<ForensicOrderV2, ForensicOrderV3, OrderV2ToV3Upcaster>()
            ]);
        using var chainScopeSp = new ServiceCollection()
            .AddSingleton(chainLog)
            .AddScoped<OrderV1ToV2Upcaster>()
            .AddScoped<OrderV2ToV3Upcaster>()
            .AddScoped<VerifyingSecondOrderHandler>()
            .AddScoped<TerminalV3OrderHandler>()
            .AddScoped<DummyOrderV1Handler>()
            .BuildServiceProvider();
        (await chainDisp.DispatchAsync("forensic.order.v1", camelBytes, TransportMessageMetadata.Create("forensic.order.v1"), chainScopeSp)).IsSuccess.Should().BeTrue();
        chainLog.ToArray().Should().Equal("V3:ORD-CAMEL");

        //     b) Handler on V1 + upcaster V1->V2 with NO V2 handler -> falls back to initialBindings V1 handler (kills L263)!
        var fallbackV1Disp = new DefaultMessageDispatcher(
            camelSer,
            middlewares: null,
            bindings: null,
            registrations: [new HandlerRegistration<ForensicOrderV1, DummyOrderV1Handler>("forensic.order.v1")],
            upcasters: [new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>()]);
        (await fallbackV1Disp.DispatchAsync("forensic.order.v1", camelBytes, TransportMessageMetadata.Create("forensic.order.v1"), chainScopeSp)).IsSuccess.Should().BeTrue();

        //     c) Handler on V1 + cycle V1->V2->V1 -> visitedClrTypes seeded with typeof(V1) detects cycle on L272/L289!
        var u21 = Substitute.For<IMessageUpcasterInvoker>();
        u21.SourceType.Returns(typeof(ForensicOrderV2));
        u21.TargetType.Returns(typeof(ForensicOrderV1));
        var seededCycleDisp = new DefaultMessageDispatcher(
            camelSer,
            middlewares: null,
            bindings: null,
            registrations: [new HandlerRegistration<ForensicOrderV1, DummyOrderV1Handler>("forensic.order.v1")],
            upcasters: [new MessageUpcasterInvoker<ForensicOrderV1, ForensicOrderV2, OrderV1ToV2Upcaster>(), u21]);
        (await seededCycleDisp.DispatchAsync("forensic.order.v1", camelBytes, TransportMessageMetadata.Create("forensic.order.v1"), chainScopeSp))
            .Error.Code.Should().Be("Messaging.UpcastCycleDetected");

        //     d) Overridden struct message on MessageContext<ForensicStockStructV1> (HasOverriddenMessage == true -> kills L214)!
        var overriddenStructBag = new ConcurrentBag<ForensicStockStructV1>();
        using var structSp = new ServiceCollection().AddSingleton(overriddenStructBag).AddScoped<StockStructV1Handler>().BuildServiceProvider();
        var overrideStructDisp = new DefaultMessageDispatcher(camelSer, [new OverrideStockStructMiddleware()]);
        overrideStructDisp.RegisterHandler<ForensicStockStructV1, StockStructV1Handler>("forensic.stock.struct.v1");
        var rawStructBytes = camelSer.Serialize(new ForensicStockStructV1(Guid.CreateVersion7(), 1));
        (await overrideStructDisp.DispatchAsync("forensic.stock.struct.v1", rawStructBytes, TransportMessageMetadata.Create("forensic.stock.struct.v1"), structSp)).IsSuccess.Should().BeTrue();
        overriddenStructBag.Should().ContainSingle(s => s.Delta == 999);

        //     e) Multi-handler dispatch without IServiceScopeFactory restores CurrentActiveHandlerType & falls back to root serviceProvider (kills L464, L477)!
        var multiQ = new ConcurrentQueue<string>();
        var bareSp = Substitute.For<IServiceProvider>();
        bareSp.GetService(typeof(IServiceScopeFactory)).Returns((object?)null);
        bareSp.GetService(typeof(MutatingFirstOrderHandler)).Returns(new MutatingFirstOrderHandler(multiQ));
        bareSp.GetService(typeof(VerifyingSecondOrderHandler)).Returns(new VerifyingSecondOrderHandler(multiQ));
        var multiBareDisp = new DefaultMessageDispatcher(camelSer);
        multiBareDisp.RegisterHandler<ForensicOrderV2, MutatingFirstOrderHandler>("forensic.order.v2");
        multiBareDisp.RegisterHandler<ForensicOrderV2, VerifyingSecondOrderHandler>("forensic.order.v2");
        DefaultMessageDispatcher.CurrentActiveHandlerType.Value = typeof(DummyOrderV1Handler);
        var v2Payload = camelSer.Serialize(new ForensicOrderV2("M-1", 10m, DateTimeOffset.UtcNow));
        (await multiBareDisp.DispatchAsync("forensic.order.v2", v2Payload, TransportMessageMetadata.Create("forensic.order.v2"), bareSp)).IsSuccess.Should().BeTrue();
        DefaultMessageDispatcher.CurrentActiveHandlerType.Value.Should().Be(typeof(DummyOrderV1Handler));
        DefaultMessageDispatcher.CurrentActiveHandlerType.Value = null;

        //     f) InMemoryMessageDeduplicationStore expired completed claim reclaim resets IsCompleted=false & refreshes LRU position (kills L179, L180)!
        var lruClock = new MutableAdvanceTimeProvider(new DateTimeOffset(2026, 12, 13, 18, 0, 0, TimeSpan.Zero));
        using var lruStore = new InMemoryMessageDeduplicationStore(maxCapacity: 2, timeProvider: lruClock);
        var cA = await lruStore.TryAcquireClaimAsync("lru-A", "t1", "h1", TimeSpan.FromSeconds(10));
        await lruStore.CompleteClaimAsync("lru-A", "t1", "h1", cA);
        _ = await lruStore.TryAcquireClaimAsync("lru-B", "t1", "h1", TimeSpan.FromSeconds(60));
        lruClock.Advance(TimeSpan.FromSeconds(15)); // lru-A is now expired while lru-B is still active
        (await lruStore.TryAcquireClaimAsync("lru-A", "t1", "h1", TimeSpan.FromSeconds(60))).Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        // Must now be InFlightConflict (IsCompleted reset to false!), NOT CompletedDuplicate!
        (await lruStore.TryAcquireClaimAsync("lru-A", "t1", "h1", TimeSpan.FromSeconds(60))).Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);
        // And lru-A was touched to MRU, so inserting lru-C must evict lru-B (keeping lru-A InFlightConflict)!
        _ = await lruStore.TryAcquireClaimAsync("lru-C", "t1", "h1", TimeSpan.FromSeconds(60));
        (await lruStore.TryAcquireClaimAsync("lru-A", "t1", "h1", TimeSpan.FromSeconds(60))).Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);
    }

    private sealed class TerminalV3OrderHandler(ConcurrentQueue<string> log) : IMessageHandler<ForensicOrderV3>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV3 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            log.Enqueue($"V3:{message.OrderId}");
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class OverrideStockStructMiddleware : IMessageMiddleware
    {
        public ValueTask<Result> InvokeAsync(MessageContext context, MessageExecutionDelegate next, CancellationToken cancellationToken = default)
        {
            context.Message = new ForensicStockStructV1(Guid.Empty, 999);
            return next(context, cancellationToken);
        }
    }

    private sealed class DummyOrderV1Handler : IMessageHandler<ForensicOrderV1>
    {
        public ValueTask<Result> HandleAsync(ForensicOrderV1 message, MessageContext context, CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(Result.Success());
    }
}
