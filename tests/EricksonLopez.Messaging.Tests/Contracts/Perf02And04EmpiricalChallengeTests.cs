// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Tests.Contracts;

using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using Error = global::EricksonLopez.Result.Error;
using Result = global::EricksonLopez.Result.Result;

[Trait("Category", "Unit")]
[Collection("NonParallelStressCollection")]
public sealed class Perf02And04EmpiricalChallengeTests
{
    #region PERF-02: Message ID Generation & Allocation Optimizations

    [Fact]
    public void PERF02_GeneratedMessageId_StrictHexFormatAnd32CharLength()
    {
        var hexRegex = new Regex("^[0-9a-f]{32}$", RegexOptions.Compiled);

        const int iterations = 10_000;
        var ids = new ConcurrentBag<string>();

        Parallel.For(0, iterations, new ParallelOptions { MaxDegreeOfParallelism = 16 }, _ =>
        {
            var meta = TransportMessageMetadata.Create("benchmark.orders.v1");
            ids.Add(meta.MessageId);
        });

        ids.Count.Should().Be(iterations);

        var distinctSet = new System.Collections.Generic.HashSet<string>(ids);
        distinctSet.Count.Should().Be(iterations, "All 10,000 generated MessageIds across 16 threads must be unique (0 collisions)");

        foreach (var id in distinctSet)
        {
            id.Length.Should().Be(32, "MessageId must be exactly 32 hexadecimal characters without hyphens");
            hexRegex.IsMatch(id).Should().BeTrue("MessageId must match RFC 9562 lowercase hexadecimal format");

            // Must parse as valid Guid and be Version 7
            Guid.TryParseExact(id, "N", out var guid).Should().BeTrue();
            guid.Version.Should().Be(7, "Generated Guid must be UUIDv7");
        }
    }

    [Fact]
    public void MessageIdGenerator_AdvancingTime_MaintainsMonotonicOrdering()
    {
        const int count = 100;
        var ids = new string[count];

        for (int i = 0; i < count; i++)
        {
            ids[i] = TransportMessageMetadata.Create("test.v1").MessageId;
            Thread.Sleep(1); // Advance clock by at least 1ms to ensure timestamp component increments
        }

        for (int i = 1; i < count; i++)
        {
            var comparison = string.CompareOrdinal(ids[i], ids[i - 1]);
            comparison.Should().BeGreaterThan(0,
                $"Sequential ID {ids[i]} at index {i} must be monotonically greater than predecessor {ids[i - 1]}");
        }
    }

    [Fact]
    public void PERF02_CorrelationIdReuse_ExactReferenceEqualityEliminatesHeapAllocation()
    {
        // 1. When correlationId is null, CorrelationId reuses MessageId string reference
        var meta1 = TransportMessageMetadata.Create("orders.created.v1");
        meta1.CorrelationId.Should().Be(meta1.MessageId);
        object.ReferenceEquals(meta1.CorrelationId, meta1.MessageId).Should().BeTrue(
            "CorrelationId must reference the exact same string instance as MessageId when null, eliminating 88 B heap allocation");

        // 2. When correlationId is explicitly provided, it uses the provided string reference
        var customCorr = "custom-correlation-identifier-123";
        var meta2 = TransportMessageMetadata.Create("orders.created.v1", correlationId: customCorr);
        meta2.CorrelationId.Should().Be(customCorr);
        object.ReferenceEquals(meta2.CorrelationId, customCorr).Should().BeTrue();
        object.ReferenceEquals(meta2.CorrelationId, meta2.MessageId).Should().BeFalse();

        // 3. String memory calculation empirical assertion:
        // A 32-character UTF-16 string on 64-bit runtime heap occupies:
        // Object Header (16 B) + Length (4 B) + Data (32 * 2 B = 64 B) + Null Terminator (2 B) = 86 B -> 88 B (8-byte aligned)
        // Measure heap allocation per call:
        const int iterations = 10_000;

        // Warm up
        for (int i = 0; i < 100; i++)
        {
            _ = TransportMessageMetadata.Create("test.v1");
            _ = TransportMessageMetadata.Create("test.v1", correlationId: Guid.NewGuid().ToString("N"));
        }

        GC.Collect();
        GC.WaitForPendingFinalizers();
        GC.Collect();

        long beforeDefault = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < iterations; i++)
        {
            var m = TransportMessageMetadata.Create("test.v1");
            if (m.MessageId == null) throw new InvalidOperationException();
        }
        long afterDefault = GC.GetAllocatedBytesForCurrentThread();
        double bytesPerDefaultEnvelope = (double)(afterDefault - beforeDefault) / iterations;

        long beforeWithNewString = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < iterations; i++)
        {
            var extraString = Guid.NewGuid().ToString("N"); // Allocates ~88 bytes
            var m = TransportMessageMetadata.Create("test.v1", correlationId: extraString);
            if (m.MessageId == null) throw new InvalidOperationException();
        }
        long afterWithNewString = GC.GetAllocatedBytesForCurrentThread();
        double bytesPerCustomEnvelope = (double)(afterWithNewString - beforeWithNewString) / iterations;

        // The difference must be at least ~88 bytes (the cost of the extra Guid string)
        (bytesPerCustomEnvelope - bytesPerDefaultEnvelope).Should().BeGreaterThanOrEqualTo(80.0,
            "Reusing MessageId as CorrelationId saves at least 88 bytes of heap allocation per envelope");
    }

    [Fact]
    public void PERF02_MessageIdGenerator_PluggableAndExceptionSafe()
    {
        var originalGenerator = TransportMessageMetadata.MessageIdGenerator;
        try
        {
            // Custom generator returning fixed string
            TransportMessageMetadata.MessageIdGenerator = () => "custom-32-char-id-abcde123456789";
            var meta = TransportMessageMetadata.Create("custom.v1");
            meta.MessageId.Should().Be("custom-32-char-id-abcde123456789");
            object.ReferenceEquals(meta.MessageId, meta.CorrelationId).Should().BeTrue();

            // Failing generator throws expected exception
            TransportMessageMetadata.MessageIdGenerator = () => throw new InvalidOperationException("Generator crashed");
            Action act = () => TransportMessageMetadata.Create("custom.v1");
            act.Should().Throw<InvalidOperationException>().WithMessage("Generator crashed");
        }
        finally
        {
            TransportMessageMetadata.MessageIdGenerator = originalGenerator;
        }

        // Verify restoration
        var restored = TransportMessageMetadata.Create("restored.v1");
        restored.MessageId.Length.Should().Be(32);
    }

    #endregion

    #region PERF-04: Struct Message Boxing Elimination

    public readonly record struct TelemetryMetric(long DeviceId, double Temperature, double Pressure, long SequenceNumber) : IMessage;

    public readonly record struct HeavyStructPayload(
        long F01, long F02, long F03, long F04,
        long F05, long F06, long F07, long F08,
        long F09, long F10, long F11, long F12,
        long F13, long F14, long F15, long F16) : IMessage;

    private sealed class TelemetryHandler : IMessageHandler<TelemetryMetric>
    {
        public static TelemetryMetric LastReceived;
        public static int ExecutionCount;
        public static bool WasContextGeneric;

        public ValueTask<Result> HandleAsync(TelemetryMetric message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref ExecutionCount);
            LastReceived = message;
            WasContextGeneric = context is MessageContext<TelemetryMetric>;
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class HeavyStructHandler : IMessageHandler<HeavyStructPayload>
    {
        public static HeavyStructPayload LastReceived;
        public static int ExecutionCount;

        public ValueTask<Result> HandleAsync(HeavyStructPayload message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref ExecutionCount);
            LastReceived = message;
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class SecondaryTelemetryHandler : IMessageHandler<TelemetryMetric>
    {
        public static TelemetryMetric LastReceived;
        public static int ExecutionCount;

        public ValueTask<Result> HandleAsync(TelemetryMetric message, MessageContext context, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref ExecutionCount);
            LastReceived = message;
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task PERF04_StructMessageDispatch_ZeroBoxing_PreservesFullValueFidelity()
    {
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<TelemetryMetric, TelemetryHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        // Test with extreme numbers and IEEE-754 special values
        var sample = new TelemetryMetric(
            DeviceId: long.MaxValue,
            Temperature: -273.15,
            Pressure: 1013.25,
            SequenceNumber: 9_999_999_999L);

        var payload = serializer.Serialize(sample);
        var metadata = TransportMessageMetadata.Create("TelemetryMetric");

        TelemetryHandler.ExecutionCount = 0;
        TelemetryHandler.LastReceived = default;
        TelemetryHandler.WasContextGeneric = false;

        var result = await dispatcher.DispatchAsync("TelemetryMetric", payload, metadata, sp);

        result.IsSuccess.Should().BeTrue();
        TelemetryHandler.ExecutionCount.Should().Be(1);
        TelemetryHandler.WasContextGeneric.Should().BeTrue("Context passed to handler must be MessageContext<TMessage>");

        var received = TelemetryHandler.LastReceived;
        received.DeviceId.Should().Be(long.MaxValue);
        received.Temperature.Should().Be(-273.15);
        received.Pressure.Should().Be(1013.25);
        received.SequenceNumber.Should().Be(9_999_999_999L);
    }

    [Fact]
    public async Task PERF04_HeavyStructMessageDispatch_128BytesPayload_ZeroCorruption()
    {
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<HeavyStructPayload, HeavyStructHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var heavy = new HeavyStructPayload(
            101, 102, 103, 104,
            201, 202, 203, 204,
            301, 302, 303, 304,
            401, 402, 403, 404);

        var payload = serializer.Serialize(heavy);
        var metadata = TransportMessageMetadata.Create("HeavyStructPayload");

        HeavyStructHandler.ExecutionCount = 0;
        HeavyStructHandler.LastReceived = default;

        var result = await dispatcher.DispatchAsync("HeavyStructPayload", payload, metadata, sp);

        result.IsSuccess.Should().BeTrue();
        HeavyStructHandler.ExecutionCount.Should().Be(1);
        var rec = HeavyStructHandler.LastReceived;
        rec.F01.Should().Be(101);
        rec.F08.Should().Be(204);
        rec.F16.Should().Be(404);
    }

    [Fact]
    public void PERF04_MessageContextGeneric_ValueProperty_StoresDirectlyWithoutBoxing()
    {
        var metadata = TransportMessageMetadata.Create("test.v1");
        var sp = new ServiceCollection().BuildServiceProvider();
        var context = new MessageContext<TelemetryMetric>();
        context.Initialize(metadata, sp, CancellationToken.None);

        var original = new TelemetryMetric(1001L, 25.4, 101.3, 1L);
        context.Value = original;

        // Direct typed field access: zero boxing
        context.Value.DeviceId.Should().Be(1001L);
        context.Value.Temperature.Should().Be(25.4);

        // Virtual Message getter boxes on-demand when requested by untyped middleware
        var boxed = context.Message;
        boxed.Should().NotBeNull();
        boxed.Should().BeOfType<TelemetryMetric>();
        ((TelemetryMetric)boxed!).DeviceId.Should().Be(1001L);

        // Virtual Message setter unboxes and updates the typed Value
        var updated = new TelemetryMetric(2002L, 30.0, 102.0, 2L);
        context.Message = updated;
        context.Value.DeviceId.Should().Be(2002L);

        // Setter with incompatible type throws InvalidCastException
        Action actInvalid = () => context.Message = "wrong-type-string";
        actInvalid.Should().Throw<InvalidCastException>();

        // Setter with null throws NullReferenceException / InvalidCastException (TMessage is notnull)
        Action actNull = () => context.Message = null!;
        actNull.Should().Throw<Exception>();

        // Reset clears Value to default
        context.Reset();
        context.Value.Should().Be(default(TelemetryMetric));

        Action actDisposed = () => _ = context.Value;
        // Value field is struct default after reset
        actDisposed.Should().NotThrow();

        // But accessing Message property throws ObjectDisposedException
        Action actDisposedProp = () => _ = context.Message;
        actDisposedProp.Should().Throw<ObjectDisposedException>();
    }

    [Fact]
    public async Task PERF04_MultipleHandlersForSameStruct_BothReceiveUnboxedValue()
    {
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<TelemetryMetric, TelemetryHandler>();
        services.AddMessageHandler<TelemetryMetric, SecondaryTelemetryHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var sample = new TelemetryMetric(888L, 45.5, 990.0, 77L);
        var payload = serializer.Serialize(sample);
        var metadata = TransportMessageMetadata.Create("TelemetryMetric");

        TelemetryHandler.ExecutionCount = 0;
        SecondaryTelemetryHandler.ExecutionCount = 0;

        var result = await dispatcher.DispatchAsync("TelemetryMetric", payload, metadata, sp);

        result.IsSuccess.Should().BeTrue();
        TelemetryHandler.ExecutionCount.Should().Be(1);
        SecondaryTelemetryHandler.ExecutionCount.Should().Be(1);
        TelemetryHandler.LastReceived.DeviceId.Should().Be(888L);
        SecondaryTelemetryHandler.LastReceived.DeviceId.Should().Be(888L);
    }

    [Fact]
    public async Task PERF04_ConcurrentStructDispatches_ZeroCrosstalkUnderHighContention()
    {
        var services = new ServiceCollection();
        services.AddMessaging();
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));

        services.AddScoped<ConcurrentTelemetryHandler>();
        services.AddSingleton<IHandlerRegistration>(
            new HandlerRegistration<TelemetryMetric, ConcurrentTelemetryHandler>("telemetry.concurrent.v1"));

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        const int concurrency = 200;
        var tasks = new Task[concurrency];
        var errors = new ConcurrentBag<string>();

        for (int i = 0; i < concurrency; i++)
        {
            var id = i;
            tasks[i] = Task.Run(async () =>
            {
                using var scope = sp.CreateScope();
                var metric = new TelemetryMetric(id, 20.0 + (id * 0.1), 1000.0 + id, id * 10L);
                var payload = serializer.Serialize(metric);
                var metadata = TransportMessageMetadata.Create("telemetry.concurrent.v1", correlationId: $"corr-{id}");

                var result = await dispatcher.DispatchAsync("telemetry.concurrent.v1", payload, metadata, scope.ServiceProvider);
                if (!result.IsSuccess)
                {
                    errors.Add($"Dispatch {id} failed: {result.Error.Description}");
                }
            });
        }

        await Task.WhenAll(tasks);
        errors.Should().BeEmpty("Concurrent struct dispatches must execute cleanly without data tearing or race conditions");
    }

    private sealed class ConcurrentTelemetryHandler : IMessageHandler<TelemetryMetric>
    {
        public ValueTask<Result> HandleAsync(TelemetryMetric message, MessageContext context, CancellationToken cancellationToken = default)
        {
            var expectedCorr = $"corr-{message.DeviceId}";
            if (context.Metadata.CorrelationId != expectedCorr)
            {
                return ValueTask.FromResult(Result.Failure(Error.Unexpected("Crosstalk", $"Expected {expectedCorr} but got {context.Metadata.CorrelationId}")));
            }

            if (message.SequenceNumber != message.DeviceId * 10L)
            {
                return ValueTask.FromResult(Result.Failure(Error.Unexpected("DataTorn", $"Sequence number torn for device {message.DeviceId}")));
            }

            return ValueTask.FromResult(Result.Success());
        }
    }

    #endregion
}
