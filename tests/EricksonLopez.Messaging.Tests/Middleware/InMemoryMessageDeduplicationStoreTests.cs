// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Reflection;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Middleware;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Middleware;

[Trait("Category", "Unit")]
public sealed class InMemoryMessageDeduplicationStoreTests
{
    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task TryAcquireAsync_NullOrWhitespaceMessageId_ThrowsArgumentException(string? messageId)
    {
        using var store = new InMemoryMessageDeduplicationStore();
        Func<Task> act = async () => await store.TryAcquireAsync(messageId!, TimeSpan.FromMinutes(1));
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData("   ")]
    public async Task ReleaseAsync_NullOrWhitespaceMessageId_ThrowsArgumentException(string? messageId)
    {
        using var store = new InMemoryMessageDeduplicationStore();
        Func<Task> act = async () => await store.ReleaseAsync(messageId!);
        await act.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task TryAcquireAsync_FirstTime_ReturnsTrue()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        var acquired = await store.TryAcquireAsync("msg-01", TimeSpan.FromMinutes(1));
        acquired.Should().BeTrue();
    }

    [Fact]
    public async Task TryAcquireAsync_ActiveEntry_ReturnsFalse()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        await store.TryAcquireAsync("msg-02", TimeSpan.FromMinutes(1));
        var duplicate = await store.TryAcquireAsync("msg-02", TimeSpan.FromMinutes(1));
        duplicate.Should().BeFalse();
    }

    [Fact]
    public async Task TryAcquireAsync_ExpiredEntry_AllowsReAcquire()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        await store.TryAcquireAsync("msg-03", TimeSpan.FromMilliseconds(10));
        await Task.Delay(30);

        var reacquired = await store.TryAcquireAsync("msg-03", TimeSpan.FromMinutes(1));
        reacquired.Should().BeTrue();
    }

    [Fact]
    public async Task ReleaseAsync_RemovesEntry_AllowsImmediateReAcquire()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        await store.TryAcquireAsync("msg-04", TimeSpan.FromMinutes(1));
        await store.ReleaseAsync("msg-04");

        var acquiredAgain = await store.TryAcquireAsync("msg-04", TimeSpan.FromMinutes(1));
        acquiredAgain.Should().BeTrue();
    }

    [Fact]
    public void CleanupExpiredEntries_MixedExpirationTimes_RemovesOnlyExpiredEntries()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        var entriesField = typeof(InMemoryMessageDeduplicationStore).GetField("_entries", BindingFlags.NonPublic | BindingFlags.Instance);
        var entries = (ConcurrentDictionary<string, DateTimeOffset>)entriesField!.GetValue(store)!;

        entries.TryAdd("expired-1", DateTimeOffset.UtcNow.AddSeconds(-20));
        entries.TryAdd("expired-2", DateTimeOffset.UtcNow.AddSeconds(-5));
        entries.TryAdd("active-1", DateTimeOffset.UtcNow.AddSeconds(120));

        var cleanupMethod = typeof(InMemoryMessageDeduplicationStore).GetMethod("CleanupExpiredEntries", BindingFlags.NonPublic | BindingFlags.Instance);
        cleanupMethod!.Invoke(store, [null]);

        entries.ContainsKey("expired-1").Should().BeFalse();
        entries.ContainsKey("expired-2").Should().BeFalse();
        entries.ContainsKey("active-1").Should().BeTrue();
    }

    [Fact]
    public void Constructor_DefaultArguments_InitializesCleanupTimer()
    {
        using var store = new InMemoryMessageDeduplicationStore();
        var timerField = typeof(InMemoryMessageDeduplicationStore).GetField("_cleanupTimer", BindingFlags.NonPublic | BindingFlags.Instance);
        timerField!.GetValue(store).Should().NotBeNull();
    }

    private sealed class FixedTimeProvider(DateTimeOffset fixedTime) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => fixedTime;
    }

    [Fact]
    public void CleanupExpiredEntries_WhenExpiryEqualsNow_RemovesEntry()
    {
        var fixedNow = new DateTimeOffset(2026, 9, 23, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new FixedTimeProvider(fixedNow);
        using var store = new InMemoryMessageDeduplicationStore(timeProvider);

        var entriesField = typeof(InMemoryMessageDeduplicationStore).GetField("_entries", BindingFlags.NonPublic | BindingFlags.Instance);
        var entries = (ConcurrentDictionary<string, DateTimeOffset>)entriesField!.GetValue(store)!;

        // Entry with expiry EXACTLY equal to now: under <= now it MUST be removed.
        // Under < now mutant it would survive.
        entries.TryAdd("exact-now", fixedNow);

        store.CleanupExpiredEntries(null);

        entries.ContainsKey("exact-now").Should().BeFalse();
    }

    [Fact]
    public async Task TryAcquireAsync_WhenExistingExpiryEqualsNow_AllowsAcquiring()
    {
        var fixedNow = new DateTimeOffset(2026, 9, 23, 12, 0, 0, TimeSpan.Zero);
        var timeProvider = new FixedTimeProvider(fixedNow);
        using var store = new InMemoryMessageDeduplicationStore(timeProvider);

        var entriesField = typeof(InMemoryMessageDeduplicationStore).GetField("_entries", BindingFlags.NonPublic | BindingFlags.Instance);
        var entries = (ConcurrentDictionary<string, DateTimeOffset>)entriesField!.GetValue(store)!;

        // Existing expiry EXACTLY equal to now: under > now (not greater), it is considered expired and acquired!
        // Under >= now mutant, it would return false!
        entries.TryAdd("exact-now-acquire", fixedNow);

        var acquired = await store.TryAcquireAsync("exact-now-acquire", TimeSpan.FromMinutes(1));
        acquired.Should().BeTrue();
    }

    [Fact]
    public void Dispose_DisposesTimer_IsIdempotent()
    {
        var store = new InMemoryMessageDeduplicationStore();
        store.Dispose();
        store.Dispose();
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(-100)]
    public void Constructor_InvalidCapacity_ThrowsArgumentOutOfRangeException(int capacity)
    {
        Action act = () => new InMemoryMessageDeduplicationStore(capacity);
        act.Should().Throw<ArgumentOutOfRangeException>();
    }

    [Fact]
    public void Constructor_WithOptions_SetsMaxCapacity()
    {
        var options = Microsoft.Extensions.Options.Options.Create(new MessageDeduplicationOptions
        {
            MaxCapacity = 42
        });
        using var store = new InMemoryMessageDeduplicationStore(options);
        store.MaxCapacity.Should().Be(42);
    }

    [Fact]
    public async Task TryAcquireAsync_ExceedingMaxCapacity_EvictsLeastRecentlyUsed()
    {
        // Capacity of 3
        using var store = new InMemoryMessageDeduplicationStore(3);
        store.MaxCapacity.Should().Be(3);

        (await store.TryAcquireAsync("m1", TimeSpan.FromMinutes(5))).Should().BeTrue();
        (await store.TryAcquireAsync("m2", TimeSpan.FromMinutes(5))).Should().BeTrue();
        (await store.TryAcquireAsync("m3", TimeSpan.FromMinutes(5))).Should().BeTrue();
        store.Count.Should().Be(3);

        // Access m1 again -> duplicate, but refreshes its recency in LRU
        (await store.TryAcquireAsync("m1", TimeSpan.FromMinutes(5))).Should().BeFalse();

        // Adding m4 must evict the least recently used, which is m2!
        (await store.TryAcquireAsync("m4", TimeSpan.FromMinutes(5))).Should().BeTrue();
        store.Count.Should().Be(3);

        // m2 was evicted, so TryAcquire for m2 should succeed as a new entry!
        (await store.TryAcquireAsync("m2", TimeSpan.FromMinutes(5))).Should().BeTrue();

        // m3 (the next oldest) should now have been evicted by m2's insertion!
        (await store.TryAcquireAsync("m3", TimeSpan.FromMinutes(5))).Should().BeTrue();
    }

    [Fact]
    public async Task TryAcquireAsync_ConcurrentHighLoad_MaintainsCapacityBound()
    {
        const int capacity = 50;
        using var store = new InMemoryMessageDeduplicationStore(capacity);

        const int iterations = 1000;
        var tasks = new Task[iterations];

        for (int i = 0; i < iterations; i++)
        {
            var msgId = $"concurrent-msg-{i % 200}"; // mixture of unique and duplicates
            tasks[i] = Task.Run(async () =>
            {
                await store.TryAcquireAsync(msgId, TimeSpan.FromMinutes(1));
            });
        }

        await Task.WhenAll(tasks);

        store.Count.Should().BeLessThanOrEqualTo(capacity);
    }

    [Fact]
    public async Task ReleaseAsync_RemovesNodeFromLruList_AllowsCapacityReuse()
    {
        using var store = new InMemoryMessageDeduplicationStore(2);

        (await store.TryAcquireAsync("a", TimeSpan.FromMinutes(5))).Should().BeTrue();
        (await store.TryAcquireAsync("b", TimeSpan.FromMinutes(5))).Should().BeTrue();
        store.Count.Should().Be(2);

        await store.ReleaseAsync("a");
        store.Count.Should().Be(1);

        (await store.TryAcquireAsync("c", TimeSpan.FromMinutes(5))).Should().BeTrue();
        store.Count.Should().Be(2);

        // b was never evicted, so acquiring b returns false
        (await store.TryAcquireAsync("b", TimeSpan.FromMinutes(5))).Should().BeFalse();
    }
}
