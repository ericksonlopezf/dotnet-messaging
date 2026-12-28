// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

using Result = EricksonLopez.Result.Result;

public sealed class IdempotencyMiddlewareIntegrationTests
{
    private sealed record TestOrder(Guid OrderId, decimal Amount) : IMessage;

    private sealed class FakeIdempotencyStore : IIdempotencyStore
    {
        private readonly ConcurrentDictionary<string, (Guid OwnerToken, int Version, DateTimeOffset ExpiresAt)> _records = new(StringComparer.Ordinal);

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

            while (true)
            {
                if (_records.TryGetValue(compoundKey, out var existing))
                {
                    if (existing.ExpiresAt > now)
                    {
                        // In-flight conflict / active claim
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.InFlightConflict,
                            existing.OwnerToken,
                            existing.Version,
                            null,
                            fingerprint));
                    }

                    // Stale / expired claim: acquired stale
                    var newToken = Guid.NewGuid();
                    var newVersion = existing.Version + 1;
                    var newExpiry = now.Add(leaseDuration);

                    if (_records.TryUpdate(compoundKey, (newToken, newVersion, newExpiry), existing))
                    {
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
                    // New claim
                    var newToken = Guid.NewGuid();
                    const int initialVersion = 1;
                    var newExpiry = now.Add(leaseDuration);

                    if (_records.TryAdd(compoundKey, (newToken, initialVersion, newExpiry)))
                    {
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
            System.Collections.Generic.IReadOnlyDictionary<string, string[]> headers,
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
            var compoundKey = $"{tenantId}:{scope}:{key.Value}";
            _records.TryRemove(compoundKey, out _);
            return Task.FromResult(true);
        }

        public Task<int> CleanupExpiredRecordsAsync(DateTimeOffset utcNow, int batchSize, CancellationToken cancellationToken)
        {
            return Task.FromResult(0);
        }
    }

    [Fact]
    public async Task Middleware_FirstExecution_AcquiresAndExecutesHandler()
    {
        var fakeStore = new FakeIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(fakeStore);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var executed = false;
        var metadata = new TransportMessageMetadata(
            MessageId: "msg-first-01",
            MessageType: "test.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-first-01");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new TestOrder(Guid.NewGuid(), 100m)
        };

        var result = await middleware.InvokeAsync(context, (ctx, ct) =>
        {
            executed = true;
            return ValueTask.FromResult(Result.Success());
        }, CancellationToken.None);

        result.IsSuccess.Should().BeTrue();
        executed.Should().BeTrue();
    }

    [Fact]
    public async Task Middleware_DuplicateExecution_SuppressesHandlerAndReturnsSuccess()
    {
        var fakeStore = new FakeIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(fakeStore);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "msg-duplicate-02",
            MessageType: "test.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-dup-02");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new TestOrder(Guid.NewGuid(), 250m)
        };

        var executionCount = 0;
        MessageExecutionDelegate handler = (ctx, ct) =>
        {
            executionCount++;
            return ValueTask.FromResult(Result.Success());
        };

        // First execution -> acquires lock and executes
        var firstResult = await middleware.InvokeAsync(context, handler, CancellationToken.None);
        firstResult.IsSuccess.Should().BeTrue();
        executionCount.Should().Be(1);

        // Second execution -> duplicate detected, handler skipped, returns Success
        var secondResult = await middleware.InvokeAsync(context, handler, CancellationToken.None);
        secondResult.IsSuccess.Should().BeTrue();
        executionCount.Should().Be(1); // Handler was NOT invoked a second time
    }

    [Fact]
    public async Task Middleware_PipelineFailure_ReleasesLockAndAllowsRetry()
    {
        var fakeStore = new FakeIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(fakeStore);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "msg-retryable-03",
            MessageType: "test.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-retry-03");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new TestOrder(Guid.NewGuid(), 50m)
        };

        // First attempt fails with transient error
        var attempt1Result = await middleware.InvokeAsync(context, (ctx, ct) =>
            ValueTask.FromResult(Result.Failure(new EricksonLopez.Result.Error("TRANSIENT", "Network error"))),
            CancellationToken.None);

        attempt1Result.IsFailure.Should().BeTrue();

        // Second attempt (retry) succeeds because failure released the lock
        var executedRetry = false;
        var attempt2Result = await middleware.InvokeAsync(context, (ctx, ct) =>
        {
            executedRetry = true;
            return ValueTask.FromResult(Result.Success());
        }, CancellationToken.None);

        attempt2Result.IsSuccess.Should().BeTrue();
        executedRetry.Should().BeTrue();
    }

    [Fact]
    public async Task Middleware_PipelineException_ReleasesLockAndAllowsSubsequentExecution()
    {
        var fakeStore = new FakeIdempotencyStore();
        var adapter = new IdempotencyStoreDeduplicationAdapter(fakeStore);
        var middleware = new MessageDeduplicationMiddleware(adapter);

        var metadata = new TransportMessageMetadata(
            MessageId: "msg-exception-04",
            MessageType: "test.order",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-ex-04");
        var context = new MessageContext(metadata, new ServiceCollection().BuildServiceProvider())
        {
            Message = new TestOrder(Guid.NewGuid(), 75m)
        };

        // First attempt throws unhandled exception
        var act = async () => await middleware.InvokeAsync(context, (ctx, ct) =>
            throw new InvalidOperationException("Fatal database failure"),
            CancellationToken.None);

        await act.Should().ThrowAsync<InvalidOperationException>();

        // Lock must have been released, so a subsequent execution can re-acquire
        var executedAfterException = false;
        var secondResult = await middleware.InvokeAsync(context, (ctx, ct) =>
        {
            executedAfterException = true;
            return ValueTask.FromResult(Result.Success());
        }, CancellationToken.None);

        secondResult.IsSuccess.Should().BeTrue();
        executedAfterException.Should().BeTrue();
    }
}
