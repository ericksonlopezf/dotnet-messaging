// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Concurrency;

using Error = global::EricksonLopez.Result.Error;
using Result = global::EricksonLopez.Result.Result;

[Collection("NonParallelStressCollection")]
[Trait("Category", "EmpiricalChallenge")]
public sealed class MilestoneRm1EmpiricalChallengeTests
{
    #region SEC-01: LRU Bounded Deduplication Store

    [Fact]
    public async Task SEC01_ConcurrentInsertion_20000Keys_Capacity1000_SizeNeverExceedsCapacity()
    {
        const int capacity = 1000;
        const int totalKeys = 20_000;
        using var store = new InMemoryMessageDeduplicationStore(capacity);

        int maxObservedCount = 0;
        var exceptions = new ConcurrentBag<Exception>();

        // Run concurrent insertions using 16 parallel workers
        await Parallel.ForAsync(0, totalKeys, new ParallelOptions { MaxDegreeOfParallelism = 16 }, async (i, ct) =>
        {
            try
            {
                var key = $"stress-key-{i}";
                await store.TryAcquireAsync(key, TimeSpan.FromMinutes(10), ct);

                // Sample count
                var count = store.Count;
                if (count > capacity)
                {
                    Interlocked.Exchange(ref maxObservedCount, Math.Max(maxObservedCount, count));
                }
            }
            catch (Exception ex)
            {
                exceptions.Add(ex);
            }
        });

        exceptions.Should().BeEmpty("No exceptions should occur during concurrent insertions");

        // Empirical check: final count must be <= capacity
        store.Count.Should().BeLessThanOrEqualTo(capacity, $"Final store size ({store.Count}) must not exceed capacity ({capacity})");

        // Empirical check: max count observed during execution must not exceed capacity (or within reasonable concurrency slack)
        maxObservedCount.Should().BeLessThanOrEqualTo(capacity, $"Observed store size ({maxObservedCount}) must never exceed capacity ({capacity})");
    }

    [Fact]
    public async Task SEC01_LruOrdering_PreservesAccessedKeys_EvictsOldestUnaccessedFirst()
    {
        const int capacity = 5;
        using var store = new InMemoryMessageDeduplicationStore(capacity);

        // 1. Fill store to capacity: k1, k2, k3, k4, k5
        for (int i = 1; i <= capacity; i++)
        {
            var acquired = await store.TryAcquireAsync($"k{i}", TimeSpan.FromMinutes(5));
            acquired.Should().BeTrue();
        }
        store.Count.Should().Be(capacity);

        // 2. Access k1 and k2 again (duplicates, recency refresh)
        var dup1 = await store.TryAcquireAsync("k1", TimeSpan.FromMinutes(5));
        dup1.Should().BeFalse("k1 is active duplicate");

        var dup2 = await store.TryAcquireAsync("k2", TimeSpan.FromMinutes(5));
        dup2.Should().BeFalse("k2 is active duplicate");

        // At this point, LRU order from oldest to newest:
        // k3 (oldest unaccessed), k4, k5, k1, k2 (most recently accessed)

        // 3. Insert k6 -> must evict k3
        var acq6 = await store.TryAcquireAsync("k6", TimeSpan.FromMinutes(5));
        acq6.Should().BeTrue();
        store.Count.Should().Be(capacity);

        // 4. Insert k7 -> must evict k4
        var acq7 = await store.TryAcquireAsync("k7", TimeSpan.FromMinutes(5));
        acq7.Should().BeTrue();
        store.Count.Should().Be(capacity);

        // 5. Verify k1 and k2 were PRESERVED and are still active
        var active1 = await store.TryAcquireAsync("k1", TimeSpan.FromMinutes(5));
        active1.Should().BeFalse("k1 should have been preserved by LRU access and remain active duplicate");

        var active2 = await store.TryAcquireAsync("k2", TimeSpan.FromMinutes(5));
        active2.Should().BeFalse("k2 should have been preserved by LRU access and remain active duplicate");

        // 6. Verify k3 and k4 were EVICTED (they are no longer in the store, so TryAcquire succeeds as new)
        var reacquired3 = await store.TryAcquireAsync("k3", TimeSpan.FromMinutes(5));
        reacquired3.Should().BeTrue("k3 was oldest unaccessed and should have been evicted first");

        var reacquired4 = await store.TryAcquireAsync("k4", TimeSpan.FromMinutes(5));
        reacquired4.Should().BeTrue("k4 was second oldest unaccessed and should have been evicted second");
    }

    [Fact]
    public async Task SEC01_ThreadSafety_HighContention_ZeroDeadlocks_AccurateDeduplication()
    {
        const int capacity = 100;
        using var store = new InMemoryMessageDeduplicationStore(capacity);

        const int numKeys = 20;
        const int attemptsPerKey = 50;
        var successesPerKey = new ConcurrentDictionary<string, int>();

        var tasks = new List<Task>();

        for (int i = 0; i < numKeys; i++)
        {
            var key = $"shared-key-{i}";
            for (int a = 0; a < attemptsPerKey; a++)
            {
                tasks.Add(Task.Run(async () =>
                {
                    var acquired = await store.TryAcquireAsync(key, TimeSpan.FromMinutes(5));
                    if (acquired)
                    {
                        successesPerKey.AddOrUpdate(key, 1, (_, count) => count + 1);
                    }
                }));
            }
        }

        // Wait with timeout to verify no deadlocks
        var allTasks = Task.WhenAll(tasks);
        var completed = await Task.WhenAny(allTasks, Task.Delay(10000));
        completed.Should().BeSameAs(allTasks, "All tasks must complete without deadlock");

        // Each key should have been successfully acquired EXACTLY ONCE
        for (int i = 0; i < numKeys; i++)
        {
            var key = $"shared-key-{i}";
            successesPerKey.TryGetValue(key, out var count);
            count.Should().Be(1, $"Key {key} should have been acquired exactly once under contention");
        }
    }

    #endregion

    #region PERF-01: MessageContext Pooling and Lifecycle

    public sealed record ChallengeClassMessage(string Data) : IMessage;

    private sealed class ContextCaptureHandler : IMessageHandler<ChallengeClassMessage>
    {
        public static readonly List<MessageContext> CapturedContexts = new();
        public static readonly object CaptureLock = new();

        public ValueTask<Result> HandleAsync(ChallengeClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            lock (CaptureLock)
            {
                CapturedContexts.Add(context);
            }

            context.Items["processed-data"] = message.Data;
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task PERF01_SequentialDispatches_ReuseSameMessageContextInstance()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(16));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<ChallengeClassMessage, ContextCaptureHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        lock (ContextCaptureHandler.CaptureLock)
        {
            ContextCaptureHandler.CapturedContexts.Clear();
        }

        const int dispatches = 5;
        for (int i = 0; i < dispatches; i++)
        {
            var payload = serializer.Serialize(new ChallengeClassMessage($"seq-{i}"));
            var metadata = TransportMessageMetadata.Create("ChallengeClassMessage");
            var result = await dispatcher.DispatchAsync("ChallengeClassMessage", payload, metadata, sp);
            result.IsSuccess.Should().BeTrue();
        }

        lock (ContextCaptureHandler.CaptureLock)
        {
            ContextCaptureHandler.CapturedContexts.Count.Should().Be(dispatches);
            var firstContext = ContextCaptureHandler.CapturedContexts[0];
            for (int i = 1; i < dispatches; i++)
            {
                object.ReferenceEquals(firstContext, ContextCaptureHandler.CapturedContexts[i])
                    .Should().BeTrue($"Sequential dispatch #{i} should reuse the identical pooled context instance");
            }
        }
    }

    [Fact]
    public async Task PERF01_ConcurrentDispatches_StateIsolation_ZeroCrossTaskContamination()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(64));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));

        services.AddScoped<IsolationCheckHandler>();
        services.AddSingleton<IHandlerRegistration>(new HandlerRegistration<ChallengeClassMessage, IsolationCheckHandler>("isolation.test.v1"));

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        const int concurrency = 50;
        var tasks = new Task[concurrency];
        var failureDescriptions = new ConcurrentBag<string>();

        for (int i = 0; i < concurrency; i++)
        {
            var taskId = i;
            tasks[i] = Task.Run(async () =>
            {
                using var scope = sp.CreateScope();
                var msg = new ChallengeClassMessage($"payload-{taskId}");
                var payload = serializer.Serialize(msg);
                var meta = TransportMessageMetadata.Create("isolation.test.v1", correlationId: $"corr-{taskId}");

                var result = await dispatcher.DispatchAsync("isolation.test.v1", payload, meta, scope.ServiceProvider);
                if (result.IsFailure)
                {
                    failureDescriptions.Add($"Task {taskId} failed: {result.Error.Description}");
                }
            });
        }

        await Task.WhenAll(tasks);
        failureDescriptions.Should().BeEmpty("All concurrent dispatches must succeed without isolation failure");
    }

    private sealed class IsolationCheckHandler : IMessageHandler<ChallengeClassMessage>
    {
        private static readonly ConcurrentDictionary<MessageContext, int> CurrentlyInUse = new();

        public async ValueTask<Result> HandleAsync(ChallengeClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            // Verify context is NOT concurrently in use by another thread
            if (CurrentlyInUse.TryAdd(context, 1) == false)
            {
                return Result.Failure(Error.Unexpected("ConcurrencyViolation", "The same context is concurrently in use by two handlers!"));
            }

            try
            {
                // Verify initial state is clean
                if (context.Items.Count != 0)
                {
                    return Result.Failure(Error.Unexpected("StateContamination", $"Items dictionary was not reset, count={context.Items.Count}"));
                }

                // Verify metadata matches message
                var expectedCorr = $"corr-{message.Data.Substring("payload-".Length)}";
                if (context.Metadata.CorrelationId != expectedCorr)
                {
                    return Result.Failure(Error.Unexpected("CorrelationMismatch", $"Expected {expectedCorr} but got {context.Metadata.CorrelationId}"));
                }

                // Mutate items
                context.Items["local-key"] = message.Data;

                // Simulate async work
                await Task.Delay(10, cancellationToken).ConfigureAwait(false);

                // Re-verify local item integrity
                if (!context.Items.TryGetValue("local-key", out var stored) || (string?)stored != message.Data)
                {
                    return Result.Failure(Error.Unexpected("DataTampered", "Items data was corrupted during execution"));
                }

                return Result.Success();
            }
            finally
            {
                CurrentlyInUse.TryRemove(context, out _);
            }
        }
    }

    [Fact]
    public async Task PERF01_ResetContext_ThrowsObjectDisposedException_OnAllProperties()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(8));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<ChallengeClassMessage, RetainingHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        RetainingHandler.RetainedContext = null;

        var payload = serializer.Serialize(new ChallengeClassMessage("test"));
        var meta = TransportMessageMetadata.Create("ChallengeClassMessage");

        var result = await dispatcher.DispatchAsync("ChallengeClassMessage", payload, meta, sp);
        result.IsSuccess.Should().BeTrue();

        var ctx = RetainingHandler.RetainedContext;
        ctx.Should().NotBeNull();

        // After dispatch finishes, ctx has been returned to pool and reset.
        // All property accessors must throw ObjectDisposedException!
        Action actMeta = () => _ = ctx!.Metadata;
        actMeta.Should().Throw<ObjectDisposedException>("Metadata access on returned context must throw");

        Action actSp = () => _ = ctx!.ServiceProvider;
        actSp.Should().Throw<ObjectDisposedException>("ServiceProvider access on returned context must throw");

        Action actCt = () => _ = ctx!.CancellationToken;
        actCt.Should().Throw<ObjectDisposedException>("CancellationToken get on returned context must throw");

        Action actSetCt = () => ctx!.CancellationToken = CancellationToken.None;
        actSetCt.Should().Throw<ObjectDisposedException>("CancellationToken set on returned context must throw");

        Action actMsg = () => _ = ctx!.Message;
        actMsg.Should().Throw<ObjectDisposedException>("Message get on returned context must throw");

        Action actSetMsg = () => ctx!.Message = "hack";
        actSetMsg.Should().Throw<ObjectDisposedException>("Message set on returned context must throw");

        Action actItems = () => _ = ctx!.Items;
        actItems.Should().Throw<ObjectDisposedException>("Items access on returned context must throw");
    }

    private sealed class RetainingHandler : IMessageHandler<ChallengeClassMessage>
    {
        public static MessageContext? RetainedContext;

        public ValueTask<Result> HandleAsync(ChallengeClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            RetainedContext = context;
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class CrashingHandler : IMessageHandler<ChallengeClassMessage>
    {
        public static MessageContext? LastContext;

        public ValueTask<Result> HandleAsync(ChallengeClassMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            LastContext = context;
            throw new InvalidOperationException("Simulated handler crash");
        }
    }

    [Fact]
    public async Task PERF01_PipelineFailureOrException_SafelyRecyclesContext()
    {
        var services = new ServiceCollection();
        services.AddMessaging(options => options.EnableMessageContextPooling(8));
        services.AddSingleton<IMessageSerializer>(new NativeAotJsonSerializer(new DefaultJsonTypeInfoResolver()));
        services.AddMessageHandler<ChallengeClassMessage, CrashingHandler>();

        using var sp = services.BuildServiceProvider();
        var dispatcher = sp.GetRequiredService<DefaultMessageDispatcher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();

        var payload = serializer.Serialize(new ChallengeClassMessage("crash"));
        var meta = TransportMessageMetadata.Create("ChallengeClassMessage");

        CrashingHandler.LastContext = null;
        var result = await dispatcher.DispatchAsync("ChallengeClassMessage", payload, meta, sp);

        // Dispatch catches handler exception and returns Result.Failure
        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.HandlerUnhandledException");

        var crashedContext = CrashingHandler.LastContext;
        crashedContext.Should().NotBeNull();

        // Even though an exception was thrown inside handler, the context MUST be reset and returned via finally
        Action actMeta = () => _ = crashedContext!.Metadata;
        actMeta.Should().Throw<ObjectDisposedException>("Context must be returned to pool and reset even when handler throws");
    }

    #endregion
}
