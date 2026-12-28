// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

public sealed class IdempotencyStoreDeduplicationAdapterTests
{
    private readonly IIdempotencyStore _mockStore = Substitute.For<IIdempotencyStore>();
    private readonly ILogger<IdempotencyStoreDeduplicationAdapter> _mockLogger = Substitute.For<ILogger<IdempotencyStoreDeduplicationAdapter>>();

    private static IdempotencyClaimResult CreateResult(
        ClaimResultStatus status,
        Guid? ownerToken = null,
        int? concurrencyVersion = null,
        CachedIdempotencyResponse? cachedResponse = null,
        string? existingFingerprint = null) =>
        new(status, ownerToken, concurrencyVersion, cachedResponse, existingFingerprint);

    [Fact]
    public void Constructor_NullStore_ThrowsArgumentNullException()
    {
        var act = () => new IdempotencyStoreDeduplicationAdapter(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("store");
    }

    [Fact]
    public void Constructor_NullOptionsInstance_ThrowsArgumentNullException()
    {
        var act = () => new IdempotencyStoreDeduplicationAdapter(_mockStore, (MessagingIdempotencyOptions)null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("options");
    }

    [Fact]
    public async Task TryAcquireAsync_NullOrWhitespaceMessageId_ThrowsArgumentException()
    {
        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);

        var act1 = async () => await adapter.TryAcquireAsync(null!, TimeSpan.FromMinutes(5));
        var act2 = async () => await adapter.TryAcquireAsync(string.Empty, TimeSpan.FromMinutes(5));
        var act3 = async () => await adapter.TryAcquireAsync("   ", TimeSpan.FromMinutes(5));

        await act1.Should().ThrowAsync<ArgumentException>();
        await act2.Should().ThrowAsync<ArgumentException>();
        await act3.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task TryAcquireAsync_CancellationTokenAlreadyCancelled_ThrowsOperationCanceledException()
    {
        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var act = async () => await adapter.TryAcquireAsync("msg-01", TimeSpan.FromMinutes(5), cts.Token);
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task TryAcquireAsync_AcquiredNew_ReturnsTrue()
    {
        var ownerToken = Guid.NewGuid();
        _mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredNew, ownerToken, 1));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        var result = await adapter.TryAcquireAsync("msg-acquired-new", TimeSpan.FromMinutes(5));

        result.Should().BeTrue();
    }

    [Fact]
    public async Task TryAcquireAsync_AcquiredStale_ReturnsTrue()
    {
        var ownerToken = Guid.NewGuid();
        _mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredStale, ownerToken, 2));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        var result = await adapter.TryAcquireAsync("msg-acquired-stale", TimeSpan.FromMinutes(5));

        result.Should().BeTrue();
    }

    [Theory]
    [InlineData(ClaimResultStatus.InFlightConflict)]
    [InlineData(ClaimResultStatus.CompletedReplay)]
    [InlineData(ClaimResultStatus.FingerprintMismatch)]
    public async Task TryAcquireAsync_NonAcquiredStatuses_ReturnsFalse(ClaimResultStatus status)
    {
        _mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(status));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        var result = await adapter.TryAcquireAsync($"msg-{status}", TimeSpan.FromMinutes(5));

        result.Should().BeFalse();
    }

    [Fact]
    public async Task TryAcquireAsync_MapsParametersCorrectly_WithDefaultOptions()
    {
        IdempotencyKey capturedKey = default;
        string? capturedScope = null;
        Guid capturedTenantId = default;
        string? capturedFingerprint = null;
        TimeSpan capturedLease = default;
        TimeSpan capturedRetention = default;

        _mockStore.TryAcquireAsync(
            Arg.Do<Guid>(t => capturedTenantId = t),
            Arg.Do<string>(s => capturedScope = s),
            Arg.Do<IdempotencyKey>(k => capturedKey = k),
            Arg.Do<string>(f => capturedFingerprint = f),
            Arg.Do<TimeSpan>(l => capturedLease = l),
            Arg.Do<TimeSpan>(r => capturedRetention = r),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredNew));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        var messageId = "msg-default-options-123";
        var ttl = TimeSpan.FromMinutes(10);

        await adapter.TryAcquireAsync(messageId, ttl);

        capturedTenantId.Should().Be(Guid.Empty);
        capturedScope.Should().Be("messaging.deduplication");
        capturedKey.Value.Should().Be(messageId);
        capturedFingerprint.Should().Be(messageId);
        capturedLease.Should().Be(ttl);
        capturedRetention.Should().Be(ttl);
    }

    [Fact]
    public async Task TryAcquireAsync_MapsParametersCorrectly_WithCustomOptions()
    {
        var customTenant = Guid.NewGuid();
        var customScope = "orders.custom.scope";
        var retentionBuffer = TimeSpan.FromMinutes(2);

        var options = new MessagingIdempotencyOptions
        {
            TenantId = customTenant,
            Scope = customScope,
            RetentionBuffer = retentionBuffer,
            FingerprintProvider = id => $"custom-fp-{id}"
        };

        IdempotencyKey capturedKey = default;
        string? capturedScope = null;
        Guid capturedTenantId = default;
        string? capturedFingerprint = null;
        TimeSpan capturedLease = default;
        TimeSpan capturedRetention = default;

        _mockStore.TryAcquireAsync(
            Arg.Do<Guid>(t => capturedTenantId = t),
            Arg.Do<string>(s => capturedScope = s),
            Arg.Do<IdempotencyKey>(k => capturedKey = k),
            Arg.Do<string>(f => capturedFingerprint = f),
            Arg.Do<TimeSpan>(l => capturedLease = l),
            Arg.Do<TimeSpan>(r => capturedRetention = r),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredNew));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore, options);
        var messageId = "msg-custom-options-456";
        var ttl = TimeSpan.FromMinutes(5);

        await adapter.TryAcquireAsync(messageId, ttl);

        capturedTenantId.Should().Be(customTenant);
        capturedScope.Should().Be(customScope);
        capturedKey.Value.Should().Be(messageId);
        capturedFingerprint.Should().Be($"custom-fp-{messageId}");
        capturedLease.Should().Be(ttl);
        capturedRetention.Should().Be(ttl + retentionBuffer);
    }

    [Fact]
    public async Task ReleaseAsync_NullOrWhitespaceMessageId_ThrowsArgumentException()
    {
        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);

        var act1 = async () => await adapter.ReleaseAsync(null!);
        var act2 = async () => await adapter.ReleaseAsync(string.Empty);
        var act3 = async () => await adapter.ReleaseAsync("   ");

        await act1.Should().ThrowAsync<ArgumentException>();
        await act2.Should().ThrowAsync<ArgumentException>();
        await act3.Should().ThrowAsync<ArgumentException>();
    }

    [Fact]
    public async Task ReleaseAsync_PreCancelledToken_ThrowsOperationCanceledException()
    {
        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var act = async () => await adapter.ReleaseAsync("msg-01", cts.Token);
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public async Task ReleaseAsync_AfterAcquire_PassesAcquiredOwnerTokenAndVersionToMarkFailedAsync()
    {
        var ownerToken = Guid.NewGuid();
        const int concurrencyVersion = 42;
        var messageId = "msg-release-after-acquire";

        _mockStore.TryAcquireAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<string>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<TimeSpan>(),
            Arg.Any<CancellationToken>())
            .Returns(CreateResult(ClaimResultStatus.AcquiredNew, ownerToken, concurrencyVersion));

        _mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        await adapter.TryAcquireAsync(messageId, TimeSpan.FromMinutes(5));

        await adapter.ReleaseAsync(messageId);

        await _mockStore.Received(1).MarkFailedAsync(
            Guid.Empty,
            "messaging.deduplication",
            Arg.Is<IdempotencyKey>(k => k.Value == messageId),
            ownerToken,
            concurrencyVersion,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ReleaseAsync_WithoutPriorAcquire_CallsMarkFailedWithDefaults()
    {
        var messageId = "msg-unacquired-release";

        _mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        await adapter.ReleaseAsync(messageId);

        await _mockStore.Received(1).MarkFailedAsync(
            Guid.Empty,
            "messaging.deduplication",
            Arg.Is<IdempotencyKey>(k => k.Value == messageId),
            Guid.Empty,
            1,
            Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task ReleaseAsync_StoreExceptionContained_DoesNotThrow()
    {
        var messageId = "msg-store-failure";

        _mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("Store connection dropped"));

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore, options: null, logger: _mockLogger);

        // Should NOT throw because of exception containment
        var act = async () => await adapter.ReleaseAsync(messageId);
        await act.Should().NotThrowAsync();
    }

    [Fact]
    public async Task ReleaseAsync_StoreCancellation_PropagatesCancellation()
    {
        var messageId = "msg-store-cancellation";

        _mockStore.MarkFailedAsync(
            Arg.Any<Guid>(),
            Arg.Any<string>(),
            Arg.Any<IdempotencyKey>(),
            Arg.Any<Guid>(),
            Arg.Any<int>(),
            Arg.Any<CancellationToken>())
            .ThrowsAsync(new OperationCanceledException());

        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);

        // Cancellation MUST propagate
        var act = async () => await adapter.ReleaseAsync(messageId);
        await act.Should().ThrowAsync<OperationCanceledException>();
    }

    [Fact]
    public void Dispose_WhenCalledMultipleTimes_CompletesWithoutError()
    {
        var adapter = new IdempotencyStoreDeduplicationAdapter(_mockStore);
        Action act = () =>
        {
            adapter.Dispose();
            adapter.Dispose();
        };

        act.Should().NotThrow();
        _mockStore.ReceivedCalls().Should().BeEmpty();
    }
}
