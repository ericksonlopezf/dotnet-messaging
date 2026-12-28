// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

public sealed class IdempotencyEmpiricalChallengeTests
{
    private static IdempotencyClaimResult CreateResult(
        ClaimResultStatus status,
        Guid? ownerToken = null,
        int? concurrencyVersion = null,
        CachedIdempotencyResponse? cachedResponse = null,
        string? existingFingerprint = null) =>
        new(status, ownerToken, concurrencyVersion, cachedResponse, existingFingerprint);

    #region Atomic Thread-Safe Test Store

    private sealed class ConcurrentAtomicIdempotencyStore : IIdempotencyStore
    {
        private sealed class Record
        {
            public Guid OwnerToken { get; set; }
            public int Version { get; set; }
            public DateTimeOffset ExpiresAt { get; set; }
            public bool Completed { get; set; }
            public string Fingerprint { get; set; } = string.Empty;
        }

        private readonly ConcurrentDictionary<string, Record> _store = new(StringComparer.Ordinal);
        private readonly object _lock = new();

        public Task<IdempotencyClaimResult> TryAcquireAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            string fingerprint,
            TimeSpan leaseDuration,
            TimeSpan retentionDuration,
            CancellationToken cancellationToken)
        {
            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            var now = DateTimeOffset.UtcNow;

            lock (_lock)
            {
                if (_store.TryGetValue(compoundKey, out var record))
                {
                    if (record.Completed)
                    {
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.CompletedReplay,
                            record.OwnerToken,
                            record.Version,
                            null,
                            record.Fingerprint));
                    }

                    if (!string.Equals(record.Fingerprint, fingerprint, StringComparison.Ordinal))
                    {
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.FingerprintMismatch,
                            record.OwnerToken,
                            record.Version,
                            null,
                            record.Fingerprint));
                    }

                    if (record.ExpiresAt > now)
                    {
                        // In-flight active lease -> conflict!
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.InFlightConflict,
                            record.OwnerToken,
                            record.Version,
                            null,
                            record.Fingerprint));
                    }

                    // Stale lease -> acquired stale!
                    var newToken = Guid.NewGuid();
                    record.OwnerToken = newToken;
                    record.Version++;
                    record.ExpiresAt = now.Add(leaseDuration);
                    record.Fingerprint = fingerprint;

                    return Task.FromResult(new IdempotencyClaimResult(
                        ClaimResultStatus.AcquiredStale,
                        newToken,
                        record.Version,
                        null,
                        fingerprint));
                }

                var initialToken = Guid.NewGuid();
                var newRecord = new Record
                {
                    OwnerToken = initialToken,
                    Version = 1,
                    ExpiresAt = now.Add(leaseDuration),
                    Completed = false,
                    Fingerprint = fingerprint
                };
                _store[compoundKey] = newRecord;

                return Task.FromResult(new IdempotencyClaimResult(
                    ClaimResultStatus.AcquiredNew,
                    initialToken,
                    1,
                    null,
                    fingerprint));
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
            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            lock (_lock)
            {
                if (_store.TryGetValue(compoundKey, out var record) && record.OwnerToken == ownerToken)
                {
                    record.Completed = true;
                    return Task.FromResult(true);
                }
                return Task.FromResult(false);
            }
        }

        public Task<bool> MarkFailedAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            Guid ownerToken,
            int concurrencyVersion,
            CancellationToken cancellationToken)
        {
            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            lock (_lock)
            {
                if (_store.TryGetValue(compoundKey, out var record) && record.OwnerToken == ownerToken)
                {
                    _store.TryRemove(compoundKey, out _);
                    return Task.FromResult(true);
                }
                return Task.FromResult(false);
            }
        }

        public Task<int> CleanupExpiredRecordsAsync(DateTimeOffset utcNow, int batchSize, CancellationToken cancellationToken)
        {
            return Task.FromResult(0);
        }

        public void ForceExpire(string key, string scope = MessagingIdempotencyOptions.DefaultScope, Guid? tenantId = null)
        {
            var compoundKey = $"{tenantId ?? Guid.Empty}:{scope}:{key}";
            lock (_lock)
            {
                if (_store.TryGetValue(compoundKey, out var record))
                {
                    record.ExpiresAt = DateTimeOffset.UtcNow.AddSeconds(-10);
                }
            }
        }
    }

    #endregion

    #region Challenge 1: High-Concurrency Claim Race Stress

    [Fact]
    public async Task EmpiricalChallenge_HighConcurrency_50TasksRaceIdenticalMessageId_ExactlyOneWinsAnd49Fail()
    {
        // Arrange
        const int concurrentTasksCount = 50;
        var store = new ConcurrentAtomicIdempotencyStore();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        const string targetMessageId = "stress-msg-identical-race-001";
        var ttl = TimeSpan.FromMinutes(5);

        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = new Task<bool>[concurrentTasksCount];

        // Act: 50 concurrent tasks release at the exact same instant
        for (var i = 0; i < concurrentTasksCount; i++)
        {
            tasks[i] = Task.Run(async () =>
            {
                await tcs.Task;
                return await adapter.TryAcquireAsync(targetMessageId, ttl);
            });
        }

        tcs.SetResult();
        var results = await Task.WhenAll(tasks);

        // Assert: Exactly 1 acquired (true) and 49 failed (false)
        var acquiredCount = results.Count(r => r);
        var failedCount = results.Count(r => !r);

        acquiredCount.Should().Be(1, "under high concurrency, exactly one task must win the claim race");
        failedCount.Should().Be(concurrentTasksCount - 1, "all 49 competing concurrent tasks must fail to acquire");
    }

    [Fact]
    public async Task EmpiricalChallenge_HighConcurrency_RepeatedRacesAcrossMultipleMessageIds_AlwaysExactlyOneWins()
    {
        // Arrange: Run 10 consecutive iterations with 50 tasks each to test sustained race resilience
        const int iterations = 10;
        const int tasksPerIteration = 50;
        var store = new ConcurrentAtomicIdempotencyStore();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(store);

        var totalAcquired = 0;
        var totalFailed = 0;

        for (var iter = 0; iter < iterations; iter++)
        {
            var messageId = $"stress-msg-iter-{iter}-{Guid.NewGuid()}";
            var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var tasks = new Task<bool>[tasksPerIteration];

            for (var i = 0; i < tasksPerIteration; i++)
            {
                tasks[i] = Task.Run(async () =>
                {
                    await tcs.Task;
                    return await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
                });
            }

            tcs.SetResult();
            var results = await Task.WhenAll(tasks);
            var won = results.Count(r => r);
            var lost = results.Count(r => !r);

            won.Should().Be(1, $"iteration {iter} must have exactly 1 winner");
            lost.Should().Be(tasksPerIteration - 1, $"iteration {iter} must have exactly 49 losers");

            totalAcquired += won;
            totalFailed += lost;
        }

        totalAcquired.Should().Be(iterations);
        totalFailed.Should().Be(iterations * (tasksPerIteration - 1));
    }

    [Fact]
    public async Task EmpiricalChallenge_HighConcurrency_MultiKeyInterleavedStress_50TasksAcross5Keys()
    {
        // Arrange: 50 tasks partitioned across 5 distinct message IDs (10 tasks per ID)
        const int totalTasks = 50;
        const int distinctKeys = 5;
        const int tasksPerKey = totalTasks / distinctKeys;

        var store = new ConcurrentAtomicIdempotencyStore();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        var keys = Enumerable.Range(0, distinctKeys).Select(k => $"key-{k}-{Guid.NewGuid()}").ToArray();

        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tasks = new Task<(string Key, bool Acquired)>[totalTasks];

        for (var i = 0; i < totalTasks; i++)
        {
            var assignedKey = keys[i % distinctKeys];
            tasks[i] = Task.Run(async () =>
            {
                await tcs.Task;
                var acquired = await adapter.TryAcquireAsync(assignedKey, TimeSpan.FromMinutes(5));
                return (Key: assignedKey, Acquired: acquired);
            });
        }

        tcs.SetResult();
        var results = await Task.WhenAll(tasks);

        // Group by key: exactly 1 winner and 9 losers per key
        foreach (var key in keys)
        {
            var keyResults = results.Where(r => r.Key == key).Select(r => r.Acquired).ToArray();
            keyResults.Length.Should().Be(tasksPerKey);
            keyResults.Count(r => r).Should().Be(1, $"key {key} must have exactly 1 winner");
            keyResults.Count(r => !r).Should().Be(tasksPerKey - 1, $"key {key} must have exactly 9 losers");
        }
    }

    [Fact]
    public async Task EmpiricalChallenge_HighConcurrency_ReleaseAllowsSubsequentWaveOf50TasksToRace()
    {
        // Wave 1: 50 tasks race
        const int tasksCount = 50;
        var store = new ConcurrentAtomicIdempotencyStore();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        const string messageId = "release-wave-race-001";

        var tcs1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wave1Tasks = new Task<bool>[tasksCount];
        for (var i = 0; i < tasksCount; i++)
        {
            wave1Tasks[i] = Task.Run(async () =>
            {
                await tcs1.Task;
                return await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
            });
        }
        tcs1.SetResult();
        var wave1Results = await Task.WhenAll(wave1Tasks);
        wave1Results.Count(r => r).Should().Be(1);

        // Winner releases the claim
        await adapter.ReleaseAsync(messageId);

        // Wave 2: 50 tasks race again after release
        var tcs2 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var wave2Tasks = new Task<bool>[tasksCount];
        for (var i = 0; i < tasksCount; i++)
        {
            wave2Tasks[i] = Task.Run(async () =>
            {
                await tcs2.Task;
                return await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
            });
        }
        tcs2.SetResult();
        var wave2Results = await Task.WhenAll(wave2Tasks);

        // Exactly 1 task in wave 2 acquires, 49 fail
        wave2Results.Count(r => r).Should().Be(1);
        wave2Results.Count(r => !r).Should().Be(tasksCount - 1);
    }

    #endregion

    #region Challenge 2: Stale Lease Acquisition & Conflict Statuses

    [Fact]
    public async Task EmpiricalChallenge_StaleLeaseAcquisition_ReturnsTrue_AndTracksUpdatedOwnerTokenAndVersion()
    {
        // Arrange
        var mockStore = Substitute.For<IIdempotencyStore>();
        var staleOwnerToken = Guid.NewGuid();
        const int staleConcurrencyVersion = 7;
        const string messageId = "stale-lease-test-01";

        mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(new IdempotencyClaimResult(
                ClaimResultStatus.AcquiredStale,
                staleOwnerToken,
                staleConcurrencyVersion,
                null,
                messageId));

        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        using var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);

        // Act: Acquire stale claim
        var acquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));

        // Assert: AcquiredStale maps to true
        acquired.Should().BeTrue("AcquiredStale must return true");

        // Act: Release the acquired claim
        await adapter.ReleaseAsync(messageId);

        // Assert: ReleaseAsync forwarded the refreshed ownerToken and concurrencyVersion from AcquiredStale
        await mockStore.Received(1).MarkFailedAsync(
            Guid.Empty,
            MessagingIdempotencyOptions.DefaultScope,
            Arg.Is<IdempotencyKey>(k => k.Value == messageId),
            staleOwnerToken,
            staleConcurrencyVersion,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task EmpiricalChallenge_StaleLeaseAcquisition_SimulatedStoreExpiration_AcquiresStaleSuccessfully()
    {
        // Arrange: Using the atomic store, acquire, force lease expiration, then re-acquire
        var store = new ConcurrentAtomicIdempotencyStore();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(store);
        const string messageId = "atomic-stale-expiration-001";

        // Step 1: Initial acquire -> AcquiredNew
        var firstAcquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
        firstAcquired.Should().BeTrue();

        // While lease is active, subsequent acquire must fail (InFlightConflict)
        var conflictAcquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
        conflictAcquired.Should().BeFalse();

        // Step 2: Simulate lease expiration in store
        store.ForceExpire(messageId);

        // Step 3: Now re-acquire must succeed as AcquiredStale
        var staleAcquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
        staleAcquired.Should().BeTrue("expired lease must be re-acquired as stale");
    }

    [Theory]
    [InlineData(ClaimResultStatus.InFlightConflict)]
    [InlineData(ClaimResultStatus.CompletedReplay)]
    [InlineData(ClaimResultStatus.FingerprintMismatch)]
    public async Task EmpiricalChallenge_ConflictStatuses_ReturnFalse_AndRecordNoActiveClaim(ClaimResultStatus conflictStatus)
    {
        // Arrange
        var mockStore = Substitute.For<IIdempotencyStore>();
        var messageId = $"conflict-status-{conflictStatus}";

        mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(new IdempotencyClaimResult(
                conflictStatus,
                Guid.NewGuid(),
                99,
                null,
                messageId));

        mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        using var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);

        // Act
        var acquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));

        // Assert: must return false
        acquired.Should().BeFalse($"{conflictStatus} must return false");

        // Act: Release
        await adapter.ReleaseAsync(messageId);

        // Assert: ReleaseAsync was called with DEFAULT tokens (Guid.Empty, 1), proving no active claim was recorded
        await mockStore.Received(1).MarkFailedAsync(
            Guid.Empty,
            MessagingIdempotencyOptions.DefaultScope,
            Arg.Is<IdempotencyKey>(k => k.Value == messageId),
            Guid.Empty,
            1,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task EmpiricalChallenge_AcquiredResultWithNullTokens_SafelyDefaultsWithoutThrowing()
    {
        // Edge case: store returns AcquiredNew with null OwnerToken and null ConcurrencyVersion
        var mockStore = Substitute.For<IIdempotencyStore>();
        const string messageId = "null-tokens-message-01";

        mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(
                ClaimResultStatus.AcquiredNew,
                ownerToken: null,
                concurrencyVersion: null));

        using var adapter = new IdempotencyStoreDeduplicationAdapter(mockStore);

        var acquired = await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));
        acquired.Should().BeTrue();

        // Release should use defaults (Guid.Empty, 1) without NRE
        var releaseAct = async () => await adapter.ReleaseAsync(messageId);
        await releaseAct.Should().NotThrowAsync();
    }

    #endregion

    #region Challenge 3: DI Registration Order Permutations & Custom Options

    [Fact]
    public void EmpiricalChallenge_DIRegistrationOrder_AddMessagingThenAddMessagingIdempotency_ResolvesAdapterSingleton()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IIdempotencyStore>());

        // Act: AddMessaging first (which calls AddDeduplication), then AddMessagingIdempotency
        services.AddMessaging(b => b.AddDeduplication());
        services.AddMessagingIdempotency();

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IMessageDeduplicationStore>();

        // Assert
        store.Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();

        // Assert only 1 IMessageDeduplicationStore is registered
        var descriptorCount = services.Count(s => s.ServiceType == typeof(IMessageDeduplicationStore));
        descriptorCount.Should().Be(1, "RemoveAll must guarantee a single IMessageDeduplicationStore registration");
    }

    [Fact]
    public void EmpiricalChallenge_DIRegistrationOrder_AddMessagingIdempotencyThenAddMessaging_ResolvesAdapterSingleton()
    {
        // Arrange
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IIdempotencyStore>());

        // Act: AddMessagingIdempotency first, then AddMessaging (which calls TryAddSingleton in AddDeduplication)
        services.AddMessagingIdempotency();
        services.AddMessaging(b => b.AddDeduplication());

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IMessageDeduplicationStore>();

        // Assert: IdempotencyStoreDeduplicationAdapter is retained, not overridden by InMemory
        store.Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();

        var descriptorCount = services.Count(s => s.ServiceType == typeof(IMessageDeduplicationStore));
        descriptorCount.Should().Be(1, "TryAddSingleton in AddDeduplication must not register a duplicate store");
    }

    [Fact]
    public void EmpiricalChallenge_DIRegistrationOrder_WithoutExplicitAddDeduplication_ResolvesAdapterSingleton()
    {
        // Sequence A: AddMessaging() -> AddMessagingIdempotency()
        var servicesA = new ServiceCollection();
        servicesA.AddLogging();
        servicesA.AddSingleton(Substitute.For<IIdempotencyStore>());
        servicesA.AddMessaging();
        servicesA.AddMessagingIdempotency();

        using var providerA = servicesA.BuildServiceProvider();
        providerA.GetRequiredService<IMessageDeduplicationStore>().Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();

        // Sequence B: AddMessagingIdempotency() -> AddMessaging()
        var servicesB = new ServiceCollection();
        servicesB.AddLogging();
        servicesB.AddSingleton(Substitute.For<IIdempotencyStore>());
        servicesB.AddMessagingIdempotency();
        servicesB.AddMessaging();

        using var providerB = servicesB.BuildServiceProvider();
        providerB.GetRequiredService<IMessageDeduplicationStore>().Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();
    }

    [Fact]
    public async Task EmpiricalChallenge_DICustomOptions_FaithfullyForwardedToIdempotencyStore()
    {
        // Arrange
        var mockStore = Substitute.For<IIdempotencyStore>();
        mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredNew));

        var expectedTenant = Guid.NewGuid();
        const string expectedScope = "orders.custom.scope";
        var expectedRetentionBuffer = TimeSpan.FromMinutes(25);
        static string CustomFingerprintProvider(string id) => $"sha256-fingerprint:{id}";

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(mockStore);

        // Act: Register with custom options via DI
        services.AddMessaging();
        services.AddMessagingIdempotency(options =>
        {
            options.TenantId = expectedTenant;
            options.Scope = expectedScope;
            options.RetentionBuffer = expectedRetentionBuffer;
            options.FingerprintProvider = CustomFingerprintProvider;
        });

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IMessageDeduplicationStore>();

        const string messageId = "order-di-custom-options-007";
        var leaseDuration = TimeSpan.FromMinutes(10);
        var expectedRetention = leaseDuration + expectedRetentionBuffer;

        await store.TryAcquireAsync(messageId, leaseDuration);

        // Assert: Verify store received exact options from DI
        await mockStore.Received(1).TryAcquireAsync(
            expectedTenant,
            expectedScope,
            Arg.Is<IdempotencyKey>(k => k.Value == messageId),
            $"sha256-fingerprint:{messageId}",
            leaseDuration,
            expectedRetention,
            Arg.Any<CancellationToken>());
    }

    #endregion
}
