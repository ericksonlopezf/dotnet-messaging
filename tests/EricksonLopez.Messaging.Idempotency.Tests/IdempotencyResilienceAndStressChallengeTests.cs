// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Linq;
using System.Net.Sockets;
using System.Reflection;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

using Result = EricksonLopez.Result.Result;

public sealed class IdempotencyResilienceAndStressChallengeTests
{
    #region Test Helpers & Fakes

    private sealed record ChallengeOrder(Guid OrderId, decimal Total) : IMessage;

    private sealed class SimulatedDatabaseException : Exception
    {
        public SimulatedDatabaseException(string message) : base(message) { }
    }

    private sealed class TestLogger<T> : ILogger<T>
    {
        public readonly ConcurrentQueue<LogEntry> Entries = new();

        public sealed record LogEntry(LogLevel Level, Exception? Exception, string Message);

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue(new LogEntry(logLevel, exception, formatter(state, exception)));
        }
    }

    private sealed class ConfigurableIdempotencyStore : IIdempotencyStore
    {
        private readonly ConcurrentDictionary<string, (Guid OwnerToken, int Version, DateTimeOffset ExpiresAt)> _records = new(StringComparer.Ordinal);

        public Exception? ExceptionToThrowOnMarkFailed { get; set; }
        public int TotalAcquisitions => _totalAcquisitions;
        public int TotalReleases => _totalReleases;

        private int _totalAcquisitions;
        private int _totalReleases;

        public Task<IdempotencyClaimResult> TryAcquireAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            string fingerprint,
            TimeSpan leaseDuration,
            TimeSpan retentionDuration,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            var now = DateTimeOffset.UtcNow;

            while (true)
            {
                if (_records.TryGetValue(compoundKey, out var existing))
                {
                    if (existing.ExpiresAt > now)
                    {
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.InFlightConflict,
                            existing.OwnerToken,
                            existing.Version,
                            null,
                            fingerprint));
                    }

                    var newToken = Guid.NewGuid();
                    var newVersion = existing.Version + 1;
                    var newExpiry = now.Add(leaseDuration);

                    if (_records.TryUpdate(compoundKey, (newToken, newVersion, newExpiry), existing))
                    {
                        Interlocked.Increment(ref _totalAcquisitions);
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.AcquiredStale,
                            newToken,
                            newVersion,
                            null,
                            fingerprint));
                    }
                }
                else
                {
                    var newToken = Guid.NewGuid();
                    const int initialVersion = 1;
                    var newExpiry = now.Add(leaseDuration);

                    if (_records.TryAdd(compoundKey, (newToken, initialVersion, newExpiry)))
                    {
                        Interlocked.Increment(ref _totalAcquisitions);
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.AcquiredNew,
                            newToken,
                            initialVersion,
                            null,
                            fingerprint));
                    }
                }
            }
        }

        public Task<bool> MarkCompletedAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            Guid ownerToken,
            int concurrencyVersion,
            int statusCode,
            IReadOnlyDictionary<string, string[]> headers,
            ReadOnlyMemory<byte> responseBody,
            TimeSpan retentionDuration,
            CancellationToken cancellationToken)
        {
            return Task.FromResult(true);
        }

        public Task<bool> MarkFailedAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            Guid ownerToken,
            int concurrencyVersion,
            CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();

            if (ExceptionToThrowOnMarkFailed is not null)
            {
                throw ExceptionToThrowOnMarkFailed;
            }

            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            _records.TryRemove(compoundKey, out _);
            Interlocked.Increment(ref _totalReleases);
            return Task.FromResult(true);
        }

        public Task<int> CleanupExpiredRecordsAsync(DateTimeOffset utcNow, int batchSize, CancellationToken cancellationToken)
        {
            return Task.FromResult(0);
        }
    }

    private static int GetActiveClaimCount(IdempotencyStoreDeduplicationAdapter adapter)
    {
        var field = typeof(IdempotencyStoreDeduplicationAdapter).GetField("_activeClaims", BindingFlags.NonPublic | BindingFlags.Instance);
        var dict = field?.GetValue(adapter) as System.Collections.ICollection;
        return dict?.Count ?? -1;
    }

    #endregion

    #region Target 1: Release Failure Exception Containment Tests

    public static TheoryData<Exception> GetUnexpectedExceptions() => new()
    {
        new SocketException((int)SocketError.ConnectionReset),
        new TimeoutException("Simulated storage operation timeout"),
        new InvalidOperationException("Simulated invalid store state"),
        new SimulatedDatabaseException("Simulated critical DB failure")
    };

    [Theory]
    [MemberData(nameof(GetUnexpectedExceptions))]
    public async Task ReleaseAsync_WhenStoreThrowsUnexpectedException_CatchesAndLogsWarningWithoutCrashing(Exception expectedException)
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        var testLogger = new TestLogger<IdempotencyStoreDeduplicationAdapter>();

        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(expectedException);

        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore, options: null, logger: testLogger);
        var messageId = $"msg-fault-{expectedException.GetType().Name}";

        // ACT: ReleaseAsync must NOT throw despite the store's severe exception
        var act = async () => await adapter.ReleaseAsync(messageId);
        await act.Should().NotThrowAsync();

        // ASSERT: Log warning was captured with the exact exception and message ID
        testLogger.Entries.Should().HaveCount(1);
        testLogger.Entries.TryPeek(out var entry).Should().BeTrue();
        entry!.Level.Should().Be(LogLevel.Warning);
        entry.Exception.Should().BeSameAs(expectedException);
        entry.Message.Should().Contain(messageId);
    }

    [Fact]
    public async Task ReleaseAsync_WhenLoggerIsNull_DoesNotThrowNullReferenceExceptionOnStoreFailure()
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new TimeoutException("Store timed out"));

        // Adapter initialized with null logger
        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore, options: null, logger: null);

        var act = async () => await adapter.ReleaseAsync("msg-null-logger");
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ReleaseAsync_WhenPreCancelled_ThrowsOperationCanceledExceptionWithoutCallingStore()
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var act = async () => await adapter.ReleaseAsync("msg-precancelled", cts.Token);
        await act.Should().ThrowAsync<OperationCanceledException>();

        await mockStore.DidNotReceiveWithAnyArgs().MarkFailedAsync(default, default!, default, default, default, default);
    }

    [Fact]
    public async Task ReleaseAsync_WhenStoreThrowsOperationCanceledException_RethrowsWithoutLoggingAsGeneralFailure()
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        var testLogger = new TestLogger<IdempotencyStoreDeduplicationAdapter>();

        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException("Operation was cancelled in store"));

        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore, options: null, logger: testLogger);

        // ACT: Cancellation MUST propagate to caller
        var act = async () => await adapter.ReleaseAsync("msg-store-cancelled");
        await act.Should().ThrowAsync<OperationCanceledException>();

        // Logger should NOT have logged this as a warning
        testLogger.Entries.Should().BeEmpty();
    }

    [Fact]
    public async Task ReleaseAsync_WhenStoreThrowsTaskCanceledException_RethrowsFaithfully()
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new TaskCanceledException());

        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);

        var act = async () => await adapter.ReleaseAsync("msg-task-cancelled");
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task ReleaseAsync_WhenStoreFails_EvictsClaimFromMemory()
    {
        var mockStore = Substitute.For<IIdempotencyStore>();
        var ownerToken = Guid.NewGuid();

        mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, ownerToken, 1, null, null));

        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new SocketException((int)SocketError.ConnectionReset));

        var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);
        var messageId = "msg-evict-on-fail";

        await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(1));
        GetActiveClaimCount(adapter).Should().Be(1);

        // Store fails during release
        await adapter.ReleaseAsync(messageId);

        // Claim must still be cleared from memory to prevent leak
        GetActiveClaimCount(adapter).Should().Be(0);
    }

    #endregion

    #region Target 2: Full Pipeline Integration with MessageDeduplicationMiddleware

    [Fact]
    public async Task Pipeline_SuccessfulDispatch_DeduplicatesSubsequentDispatches()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "order-success-01",
            MessageType: "orders.challenge.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-01");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new ChallengeOrder(Guid.NewGuid(), 199.99m)
        };

        var handlerInvocations = 0;
        MessageExecutionDelegate handler = (ctx, ct) =>
        {
            Interlocked.Increment(ref handlerInvocations);
            return ValueTask.FromResult(Result.Success());
        };

        // First dispatch -> acquired and executed
        var result1 = await middleware.InvokeAsync(context, handler, CancellationToken.None);
        result1.IsSuccess.Should().BeTrue();
        handlerInvocations.Should().Be(1);

        // Second duplicate dispatch -> suppressed by deduplication middleware
        var result2 = await middleware.InvokeAsync(context, handler, CancellationToken.None);
        result2.IsSuccess.Should().BeTrue();
        handlerInvocations.Should().Be(1); // Handler was not invoked again

        // Third duplicate dispatch -> suppressed
        var result3 = await middleware.InvokeAsync(context, handler, CancellationToken.None);
        result3.IsSuccess.Should().BeTrue();
        handlerInvocations.Should().Be(1);
    }

    [Fact]
    public async Task Pipeline_RetryAfterFailure_ReleasesLeaseAndAllowsSubsequentSuccess()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "order-retry-02",
            MessageType: "orders.challenge.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-02");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new ChallengeOrder(Guid.NewGuid(), 50.00m)
        };

        var attempt = 0;
        MessageExecutionDelegate flakyHandler = (ctx, ct) =>
        {
            attempt++;
            if (attempt == 1)
            {
                return ValueTask.FromResult(Result.Failure(new EricksonLopez.Result.Error("DOWNSTREAM_UNAVAILABLE", "Service is down")));
            }
            return ValueTask.FromResult(Result.Success());
        };

        // First attempt fails -> middleware releases the lease
        var attempt1 = await middleware.InvokeAsync(context, flakyHandler, CancellationToken.None);
        attempt1.IsFailure.Should().BeTrue();
        attempt.Should().Be(1);

        // Second attempt (retry) acquires the released lease and succeeds
        var attempt2 = await middleware.InvokeAsync(context, flakyHandler, CancellationToken.None);
        attempt2.IsSuccess.Should().BeTrue();
        attempt.Should().Be(2);

        // Third attempt (duplicate after success) is suppressed
        var attempt3 = await middleware.InvokeAsync(context, flakyHandler, CancellationToken.None);
        attempt3.IsSuccess.Should().BeTrue();
        attempt.Should().Be(2); // No 3rd execution
    }

    [Fact]
    public async Task Pipeline_RetryAfterUnhandledException_ReleasesLeaseAndAllowsSubsequentExecution()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "order-exception-03",
            MessageType: "orders.challenge.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-03");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new ChallengeOrder(Guid.NewGuid(), 85.00m)
        };

        var attempts = 0;
        MessageExecutionDelegate explodingHandler = (ctx, ct) =>
        {
            attempts++;
            if (attempts == 1)
            {
                throw new InvalidOperationException("Fatal database connection crash");
            }
            return ValueTask.FromResult(Result.Success());
        };

        // First attempt throws unhandled exception -> middleware releases lease and rethrows
        var act = async () => await middleware.InvokeAsync(context, explodingHandler, CancellationToken.None);
        await act.Should().ThrowAsync<InvalidOperationException>().WithMessage("Fatal database connection crash");
        attempts.Should().Be(1);

        // Second attempt acquires the lease and succeeds
        var attempt2 = await middleware.InvokeAsync(context, explodingHandler, CancellationToken.None);
        attempt2.IsSuccess.Should().BeTrue();
        attempts.Should().Be(2);
    }

    [Fact]
    public async Task Pipeline_ExceptionMaskingPrevention_WhenStoreFailsDuringHandlerException_PreservesOriginalException()
    {
        // Challenge: If the pipeline throws an exception, and ReleaseAsync triggers a store failure (e.g. SocketException),
        // the original domain exception MUST NOT be masked by the store exception.
        var store = new ConfigurableIdempotencyStore
        {
            ExceptionToThrowOnMarkFailed = new SocketException((int)SocketError.NetworkDown)
        };

        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "order-masking-04",
            MessageType: "orders.challenge.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-04");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new ChallengeOrder(Guid.NewGuid(), 99.00m)
        };

        var originalException = new InvalidOperationException("Original domain business failure");

        // ACT: Invoke with failing handler
        var act = async () => await middleware.InvokeAsync(context, (ctx, ct) => throw originalException, CancellationToken.None);

        // ASSERT: Original exception was preserved and propagated unmasked
        var thrown = await act.Should().ThrowAsync<InvalidOperationException>();
        thrown.Which.Should().BeSameAs(originalException);
    }

    [Fact]
    public async Task Pipeline_HighConcurrency_ExactlyOneTaskExecutesHandlerOthersSuppressed()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var messageId = $"order-concurrent-{Guid.NewGuid():N}";
        const int concurrentTasks = 50;
        var handlerExecutionCount = 0;

        using var startSignal = new ManualResetEventSlim(false);

        var tasks = new Task<Result>[concurrentTasks];
        for (var i = 0; i < concurrentTasks; i++)
        {
            var taskIndex = i;
            tasks[i] = Task.Run(async () =>
            {
                var metadata = new TransportMessageMetadata(
                    MessageId: messageId,
                    MessageType: "orders.challenge.order",
                    Timestamp: DateTimeOffset.UtcNow,
                    CorrelationId: $"corr-{taskIndex}");
                var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
                {
                    Message = new ChallengeOrder(Guid.NewGuid(), 10m * (taskIndex + 1))
                };

                startSignal.Wait();

                return await middleware.InvokeAsync(context, async (ctx, ct) =>
                {
                    Interlocked.Increment(ref handlerExecutionCount);
                    await Task.Delay(10, ct); // simulate small processing work
                    return Result.Success();
                }, CancellationToken.None);
            });
        }

        // Release all concurrent tasks at once
        startSignal.Set();
        var results = await Task.WhenAll(tasks);

        // Exactly ONE task should have executed the handler
        handlerExecutionCount.Should().Be(1);

        // ALL 50 tasks must return Result.Success (1 from handler, 49 from deduplication suppression)
        foreach (var res in results)
        {
            res.IsSuccess.Should().BeTrue();
        }
    }

    [Fact]
    public async Task Pipeline_HighThroughputMixedStream_ProcessesAllUniqueAndDeduplicatesDuplicates()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        const int uniqueKeys = 50;
        const int duplicatesPerKey = 10;
        var executedUniqueKeys = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);

        var dispatches = new List<(string Key, MessageContext Context)>();
        for (var k = 0; k < uniqueKeys; k++)
        {
            var key = $"batch-key-{k}";
            for (var d = 0; d < duplicatesPerKey; d++)
            {
                var metadata = new TransportMessageMetadata(
                    MessageId: key,
                    MessageType: "orders.challenge.order",
                    Timestamp: DateTimeOffset.UtcNow,
                    CorrelationId: $"corr-{k}-{d}");
                var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
                {
                    Message = new ChallengeOrder(Guid.NewGuid(), 100m)
                };
                dispatches.Add((key, context));
            }
        }

        // Run all 500 dispatches concurrently
        var results = await Task.WhenAll(dispatches.Select(d =>
            middleware.InvokeAsync(d.Context, (ctx, ct) =>
            {
                executedUniqueKeys.AddOrUpdate(d.Key, 1, (_, count) => count + 1);
                return ValueTask.FromResult(Result.Success());
            }, CancellationToken.None).AsTask()));

        // All 500 dispatches must succeed
        results.All(r => r.IsSuccess).Should().BeTrue();

        // Exactly 50 unique keys executed, and each executed exactly ONCE
        executedUniqueKeys.Should().HaveCount(uniqueKeys);
        foreach (var kvp in executedUniqueKeys)
        {
            kvp.Value.Should().Be(1, $"Key '{kvp.Key}' should have executed exactly once.");
        }
    }

    #endregion

    #region Target 3: Active Claim Cache Stress & Pruning Tests

    [Fact]
    public async Task ActiveClaimCache_ExceedingThreshold_TriggersPruningAndBoundsMemory()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);

        // We acquire 12,000 items with a 1-millisecond lease duration
        const int totalItems = 12_000;
        var shortLease = TimeSpan.FromMilliseconds(1);

        for (var i = 0; i < totalItems; i++)
        {
            await adapter.TryAcquireAsync($"msg-stress-{i}", shortLease);
            if (i == 9_999)
            {
                // Wait briefly so items 0..9999 expire before crossing 10,000
                await Task.Delay(10);
            }
        }

        // After crossing 10,000, PruneExpiredClaims() was triggered.
        // Because the first 10,000 items had already expired, the cache count must be drastically reduced!
        var remainingCount = GetActiveClaimCount(adapter);
        remainingCount.Should().BeLessThan(3_000, "Pruning must evict expired claims to bound memory.");
    }

    [Fact]
    public async Task ActiveClaimCache_Pruning_EvictsExpiredClaimsWhilePreservingActiveClaims()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);

        // 1. Acquire 5 long-lived active claims (1 hour expiration)
        var activeMessageIds = new List<string>();
        for (var i = 0; i < 5; i++)
        {
            var id = $"msg-active-{i}";
            activeMessageIds.Add(id);
            await adapter.TryAcquireAsync(id, TimeSpan.FromHours(1));
        }

        // 2. Acquire 9,995 short-lived claims (1ms expiration), bringing total to 10,000 (not exceeding threshold yet)
        for (var i = 0; i < 9_995; i++)
        {
            await adapter.TryAcquireAsync($"msg-expired-{i}", TimeSpan.FromMilliseconds(1));
        }

        // Wait for the 9,995 short-lived claims to pass their expiration
        await Task.Delay(25);

        // 3. Acquire 1 more claim to cross the 10,000 threshold and trigger PruneExpiredClaims()
        await adapter.TryAcquireAsync("msg-trigger-prune", TimeSpan.FromMinutes(1));

        // 4. Verify cache count has been pruned down (only the 5 active + 1 trigger remain)
        var count = GetActiveClaimCount(adapter);
        count.Should().Be(6, "All 10,000 expired claims should be evicted, leaving only 5 active + 1 trigger claim.");

        // 5. Verify the active claims can still be released and pass their stored owner tokens to MarkFailedAsync
        foreach (var id in activeMessageIds)
        {
            await adapter.ReleaseAsync(id);
        }

        // All 5 active claims released -> count drops to 1 (the trigger claim)
        GetActiveClaimCount(adapter).Should().Be(1);
    }

    [Fact]
    public async Task ActiveClaimCache_HighConcurrentAcquisitionsAndReleases_ZeroDeadlocksAndZeroLeaks()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);

        const int workerCount = 10;
        const int operationsPerWorker = 500;
        var totalOps = workerCount * operationsPerWorker;

        var tasks = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            var workerId = w;
            tasks[w] = Task.Run(async () =>
            {
                for (var i = 0; i < operationsPerWorker; i++)
                {
                    var messageId = $"concurrent-worker-{workerId}-item-{i}";
                    var acquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
                    acquired.Should().BeTrue();

                    // Immediately release half, and let the other half be released later
                    if (i % 2 == 0)
                    {
                        await adapter.ReleaseAsync(messageId);
                    }
                }
            });
        }

        await Task.WhenAll(tasks);

        // Exactly half (totalOps / 2) remain
        GetActiveClaimCount(adapter).Should().Be(totalOps / 2);

        // Now release the remaining half concurrently
        var releaseTasks = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            var workerId = w;
            releaseTasks[w] = Task.Run(async () =>
            {
                for (var i = 0; i < operationsPerWorker; i++)
                {
                    if (i % 2 != 0)
                    {
                        var messageId = $"concurrent-worker-{workerId}-item-{i}";
                        await adapter.ReleaseAsync(messageId);
                    }
                }
            });
        }

        await Task.WhenAll(releaseTasks);

        // Every single claim released -> active claims must be exactly 0
        GetActiveClaimCount(adapter).Should().Be(0);
        store.TotalAcquisitions.Should().Be(totalOps);
        store.TotalReleases.Should().Be(totalOps);
    }

    [Fact]
    public void ActiveClaimCache_Dispose_ClearsAllTrackedClaimsAndIsIdempotent()
    {
        var store = new ConfigurableIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(store);

        // Acquire 100 items
        for (var i = 0; i < 100; i++)
        {
            adapter.TryAcquireAsync($"msg-dispose-{i}", TimeSpan.FromMinutes(10)).AsTask().GetAwaiter().GetResult();
        }

        GetActiveClaimCount(adapter).Should().Be(100);

        // Dispose once
        adapter.Dispose();
        GetActiveClaimCount(adapter).Should().Be(0);

        // Dispose again (should be completely safe and idempotent)
        adapter.Dispose();
        GetActiveClaimCount(adapter).Should().Be(0);
    }

    #endregion
}
