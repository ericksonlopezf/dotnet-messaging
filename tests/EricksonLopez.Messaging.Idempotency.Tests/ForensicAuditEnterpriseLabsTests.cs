// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Linq;
using System.Reflection;
using System.Text.Json.Serialization;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

using Error = EricksonLopez.Result.Error;
using Result = EricksonLopez.Result.Result;

[MessageType("erp.sales.confirmed.v1")]
public sealed record ErpSaleConfirmedEvent([property: PartitionKey] Guid OrderId, string TenantCode, decimal TotalAmount) : IIntegrationEvent, IMessage
{
    public EventId Id { get; init; } = EventId.New();
    public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
}

[MessageType("fiscal.invoice-issued.v1")]
public sealed record ElectronicInvoiceIssuedV1(Guid InvoiceId, decimal NetAmount) : IMessage;

[MessageType("fiscal.invoice-issued.v2")]
public sealed record ElectronicInvoiceIssuedV2(Guid InvoiceId, decimal NetAmount, decimal TaxRate) : IMessage;

[MessageType("fiscal.invoice-issued.v3")]
public sealed record ElectronicInvoiceIssuedV3(Guid InvoiceId, decimal NetAmount, decimal TaxAmount, decimal GrossAmount, string Currency) : IMessage;

[MessageType("payments.authorized.v1")]
public sealed record PaymentAuthorizedMessage(Guid PaymentId, decimal Amount, bool IsPoison) : IMessage;

[JsonSourceGenerationOptions(PropertyNamingPolicy = JsonKnownNamingPolicy.CamelCase)]
[JsonSerializable(typeof(ErpSaleConfirmedEvent))]
[JsonSerializable(typeof(ElectronicInvoiceIssuedV1))]
[JsonSerializable(typeof(ElectronicInvoiceIssuedV2))]
[JsonSerializable(typeof(ElectronicInvoiceIssuedV3))]
[JsonSerializable(typeof(PaymentAuthorizedMessage))]
internal sealed partial class EnterpriseLabsJsonContext : JsonSerializerContext
{
}

[Trait("Category", "EnterpriseLab")]
public sealed class ForensicAuditEnterpriseLabsTests
{
    private sealed class ManualTimeProvider : TimeProvider
    {
        private long _utcTicks = new DateTimeOffset(2026, 11, 15, 8, 0, 0, TimeSpan.Zero).UtcTicks;

        public override DateTimeOffset GetUtcNow() => new(Interlocked.Read(ref _utcTicks), TimeSpan.Zero);

        public void Advance(TimeSpan delta) => Interlocked.Add(ref _utcTicks, delta.Ticks);
    }

    private sealed class LifecycleVerifyingIdempotencyStore : IIdempotencyStore
    {
        private readonly ManualTimeProvider _clock;
        private readonly ConcurrentDictionary<string, RecordState> _records = new(StringComparer.Ordinal);

        private readonly record struct RecordState(
            bool IsCompleted,
            Guid OwnerToken,
            int Version,
            DateTimeOffset LeaseExpiresAt,
            DateTimeOffset RetentionExpiresAt);

        public LifecycleVerifyingIdempotencyStore(ManualTimeProvider clock) => _clock = clock;

        public Task<IdempotencyClaimResult> TryAcquireAsync(
            Guid tenantId,
            string scope,
            IdempotencyKey key,
            string fingerprint,
            TimeSpan leaseDuration,
            TimeSpan retentionDuration,
            CancellationToken cancellationToken)
        {
            var compound = $"{tenantId}:{scope}:{key.Value}";
            var now = _clock.GetUtcNow();

            while (true)
            {
                if (_records.TryGetValue(compound, out var existing))
                {
                    if (existing.IsCompleted && existing.RetentionExpiresAt > now)
                    {
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.CompletedReplay,
                            existing.OwnerToken,
                            existing.Version,
                            null,
                            fingerprint));
                    }

                    if (!existing.IsCompleted && existing.LeaseExpiresAt > now)
                    {
                        return Task.FromResult(new IdempotencyClaimResult(
                            ClaimResultStatus.InFlightConflict,
                            existing.OwnerToken,
                            existing.Version,
                            null,
                            fingerprint));
                    }

                    var staleToken = Guid.NewGuid();
                    var nextVer = existing.Version + 1;
                    var updated = new RecordState(false, staleToken, nextVer, now.Add(leaseDuration), now.Add(retentionDuration));
                    if (_records.TryUpdate(compound, updated, existing))
                    {
                        return Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredStale, staleToken, nextVer, null, fingerprint));
                    }
                }
                else
                {
                    var token = Guid.NewGuid();
                    var created = new RecordState(false, token, 1, now.Add(leaseDuration), now.Add(retentionDuration));
                    if (_records.TryAdd(compound, created))
                    {
                        return Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, token, 1, null, fingerprint));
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
            var compound = $"{tenantId}:{scope}:{key.Value}";
            var now = _clock.GetUtcNow();
            if (_records.TryGetValue(compound, out var existing))
            {
                _records[compound] = existing with
                {
                    IsCompleted = true,
                    RetentionExpiresAt = now.Add(retentionDuration)
                };
            }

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
            _records.TryRemove($"{tenantId}:{scope}:{key.Value}", out _);
            return Task.FromResult(true);
        }

        public Task<int> CleanupExpiredRecordsAsync(DateTimeOffset utcNow, int batchSize, CancellationToken cancellationToken) =>
            Task.FromResult(0);
    }

    private sealed class InventoryReserveHandler : IMessageHandler<ErpSaleConfirmedEvent>
    {
        private readonly ConcurrentBag<(string Tenant, Guid OrderId)> _reservations;
        public InventoryReserveHandler(ConcurrentBag<(string Tenant, Guid OrderId)> reservations) => _reservations = reservations;

        public ValueTask<Result> HandleAsync(ErpSaleConfirmedEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            _reservations.Add((context.Metadata.TenantId ?? message.TenantCode, message.OrderId));
            return ValueTask.FromResult(Result.Success());
        }
    }

    private sealed class AccountingJournalHandler : IMessageHandler<ErpSaleConfirmedEvent>
    {
        private readonly ConcurrentBag<(string Tenant, Guid OrderId, string CorrelationId)> _journals;
        private readonly ConcurrentDictionary<string, int> _attempts = new(StringComparer.Ordinal);

        public AccountingJournalHandler(ConcurrentBag<(string Tenant, Guid OrderId, string CorrelationId)> journals) =>
            _journals = journals;

        public ValueTask<Result> HandleAsync(ErpSaleConfirmedEvent message, MessageContext context, CancellationToken cancellationToken = default)
        {
            var key = $"{context.Metadata.TenantId}:{message.OrderId}";
            if (_attempts.AddOrUpdate(key, 1, (_, c) => c + 1) == 1)
            {
                // Transient accounting failure on attempt #1
                return ValueTask.FromResult(Result.Failure(Error.Failure("Accounting.TransientLock", "Ledger row lock timeout")));
            }

            _journals.Add((context.Metadata.TenantId ?? message.TenantCode, message.OrderId, context.Metadata.CorrelationId));
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task LabA_MultiTenantErpWithEventsBridgeAndDistributedIdempotency_GuaranteesZeroCrossTenantSuppressionAndPostLeaseCompletionFencing()
    {
        // Covers Enterprise Lab A + ELM-ADV-035 + ELM-ADV-053 + ELM-ADV-054 + ELM-ADV-055
        var clock = new ManualTimeProvider();
        var store = new LifecycleVerifyingIdempotencyStore(clock);
        var reservations = new ConcurrentBag<(string Tenant, Guid OrderId)>();
        var journals = new ConcurrentBag<(string Tenant, Guid OrderId, string CorrelationId)>();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IIdempotencyStore>(store);
        services.AddSingleton(reservations);
        services.AddSingleton(journals);
        services.AddSingleton<IJsonTypeInfoResolver>(EnterpriseLabsJsonContext.Default);

        services.AddMessaging(opts =>
        {
            opts.AddExceptionHandling();
            opts.AddDeduplication(d => d.Expiration = TimeSpan.FromSeconds(30));
            opts.AddRetry(r =>
            {
                r.MaxRetries = 2;
                r.InitialDelay = TimeSpan.FromMilliseconds(1);
            });
            opts.EnableMessageContextPooling(maximumRetained: 64);
        });
        services.AddMessagingIdempotency(o => o.WithRetentionBuffer(TimeSpan.FromHours(1)));
        services.AddMessagingEventPublisher();
        services.AddMessageHandler<ErpSaleConfirmedEvent, InventoryReserveHandler>();
        services.AddMessageHandler<ErpSaleConfirmedEvent, AccountingJournalHandler>();

        await using var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var eventBridge = sp.GetRequiredService<IEventPublisher>();
        var adapter = (IdempotencyStoreDeduplicationAdapter)sp.GetRequiredService<IMessageDeduplicationStore>();

        await consumer.StartAsync();

        var orderAlpha = Guid.NewGuid();
        var orderBeta = Guid.NewGuid();
        var orderGamma = Guid.NewGuid();

        // 1. Deliberate MessageId collision ("shared-natural-id-001") across tenant-alpha and tenant-beta
        var saleAlpha = new ErpSaleConfirmedEvent(orderAlpha, "tenant-alpha", 1500.00m);
        var saleBeta = new ErpSaleConfirmedEvent(orderBeta, "tenant-beta", 2750.50m);

        await publisher.PublishAsync(saleAlpha, new MessagePublishOptions
        {
            MessageId = "shared-natural-id-001",
            TenantId = "tenant-alpha",
            CorrelationId = "corr-alpha"
        });
        await publisher.PublishAsync(saleBeta, new MessagePublishOptions
        {
            MessageId = "shared-natural-id-001",
            TenantId = "tenant-beta",
            CorrelationId = "corr-beta"
        });

        // 2. Domain event published via MessagingEventPublisher bridge for tenant-gamma
        var saleGamma = new ErpSaleConfirmedEvent(orderGamma, "tenant-gamma", 990.00m);
        await eventBridge.PublishAsync(saleGamma);

        await Task.Delay(150);

        // 3. Advance clock by 45 seconds (> 30s leaseDuration, < 1h retentionDuration) and replay duplicate for tenant-alpha!
        // Because CompleteClaimAsync called MarkCompletedAsync, the late duplicate MUST be suppressed (ELM-ADV-053)!
        clock.Advance(TimeSpan.FromSeconds(45));
        await publisher.PublishAsync(saleAlpha, new MessagePublishOptions
        {
            MessageId = "shared-natural-id-001",
            TenantId = "tenant-alpha",
            CorrelationId = "corr-alpha"
        });

        await Task.Delay(100);
        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();

        // Both InventoryReserveHandler AND AccountingJournalHandler executed exactly once per (tenant, order)!
        reservations.Should().HaveCount(3);
        journals.Should().HaveCount(3);
        reservations.Select(r => r.OrderId).Should().BeEquivalentTo([orderAlpha, orderBeta, orderGamma]);
        journals.Select(j => j.OrderId).Should().BeEquivalentTo([orderAlpha, orderBeta, orderGamma]);
        journals.Single(j => j.OrderId == orderAlpha).CorrelationId.Should().Be("corr-alpha");
        journals.Single(j => j.OrderId == orderBeta).CorrelationId.Should().Be("corr-beta");

        // Zero leaked entries in _activeClaims on lifecycle path
        var activeClaimsField = typeof(IdempotencyStoreDeduplicationAdapter).GetField("_activeClaims", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var activeClaims = (System.Collections.ICollection)activeClaimsField.GetValue(adapter)!;
        activeClaims.Count.Should().Be(0);
    }

    private sealed class InvoiceV1ToV2Upcaster : IMessageUpcaster<ElectronicInvoiceIssuedV1, ElectronicInvoiceIssuedV2>
    {
        public ElectronicInvoiceIssuedV2 Upcast(ElectronicInvoiceIssuedV1 oldMessage, TransportMessageMetadata metadata) =>
            new(oldMessage.InvoiceId, oldMessage.NetAmount, 0.18m);
    }

    private sealed class InvoiceV2ToV3Upcaster : IMessageUpcaster<ElectronicInvoiceIssuedV2, ElectronicInvoiceIssuedV3>
    {
        public ElectronicInvoiceIssuedV3 Upcast(ElectronicInvoiceIssuedV2 oldMessage, TransportMessageMetadata metadata)
        {
            var tax = decimal.Round(oldMessage.NetAmount * oldMessage.TaxRate, 4, MidpointRounding.ToEven);
            return new ElectronicInvoiceIssuedV3(oldMessage.InvoiceId, oldMessage.NetAmount, tax, oldMessage.NetAmount + tax, "DOP");
        }
    }

    private sealed class ElectronicInvoiceV3State
    {
        public readonly ConcurrentBag<ElectronicInvoiceIssuedV3> Accepted = new();
        public int ValidationAttempts;
    }

    private sealed class ElectronicInvoiceV3Handler : IMessageHandler<ElectronicInvoiceIssuedV3>
    {
        private readonly ElectronicInvoiceV3State _state;
        public ElectronicInvoiceV3Handler(ElectronicInvoiceV3State state) => _state = state;

        public ValueTask<Result> HandleAsync(ElectronicInvoiceIssuedV3 message, MessageContext context, CancellationToken cancellationToken = default)
        {
            if (message.NetAmount <= 0m)
            {
                Interlocked.Increment(ref _state.ValidationAttempts);
                return ValueTask.FromResult(Result.Failure(Error.Validation("Invoice.InvalidAmount", "Net amount must be positive.")));
            }

            _state.Accepted.Add(message);
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task LabB_ElectronicInvoicingMultiHopUpcastingValidationRejectionAndDeferredDelivery_PreservesDecimalPrecisionWithoutRetryStorm()
    {
        // Covers Enterprise Lab B + ELM-ADV-024 + ELM-ADV-025 + ELM-ADV-028 + ELM-ADV-038
        var handlerState = new ElectronicInvoiceV3State();
        var dlqMessages = new ConcurrentBag<DeadLetterReason>();
        var customDlq = new CapturingDlq(dlqMessages);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IJsonTypeInfoResolver>(EnterpriseLabsJsonContext.Default);
        services.AddSingleton(handlerState);
        services.AddSingleton<IDeadLetterQueue>(customDlq);

        services.AddMessaging(opts =>
        {
            opts.AddExceptionHandling();
            opts.AddUpcasting();
            opts.AddRetry(r =>
            {
                r.MaxRetries = 4;
                r.InitialDelay = TimeSpan.FromMilliseconds(1);
                r.ShouldRetry = err => err.Type != EricksonLopez.Result.ErrorType.Validation;
            });
        });

        services.AddMessageHandler<ElectronicInvoiceIssuedV3, ElectronicInvoiceV3Handler>();
        services.AddMessageUpcaster<ElectronicInvoiceIssuedV1, ElectronicInvoiceIssuedV2, InvoiceV1ToV2Upcaster>();
        services.AddMessageUpcaster<ElectronicInvoiceIssuedV2, ElectronicInvoiceIssuedV3, InvoiceV2ToV3Upcaster>();

        await using var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();
        var publisher = sp.GetRequiredService<IMessagePublisher>();
        var serializer = sp.GetRequiredService<IMessageSerializer>();
        var deferTransport = (IDeferableMessageTransport)sp.GetRequiredService<IMessageTransport>();

        await consumer.StartAsync();

        // Rolling deployment: V1, V2, V3 valid invoices + 1 invalid negative V1 invoice + 1 deferred V3 invoice
        var idV1 = Guid.NewGuid();
        var idV2 = Guid.NewGuid();
        var idV3 = Guid.NewGuid();
        var idDeferred = Guid.NewGuid();

        await publisher.PublishAsync(new ElectronicInvoiceIssuedV1(idV1, 1234.5678m));
        await publisher.PublishAsync(new ElectronicInvoiceIssuedV2(idV2, 2000.00m, 0.18m));
        await publisher.PublishAsync(new ElectronicInvoiceIssuedV3(idV3, 500.00m, 90.00m, 590.00m, "USD"));
        await publisher.PublishAsync(new ElectronicInvoiceIssuedV1(Guid.NewGuid(), -50.00m));

        var deferredInvoice = new ElectronicInvoiceIssuedV3(idDeferred, 300.00m, 54.00m, 354.00m, "DOP");
        await deferTransport.DeferRawAsync(
            "fiscal.invoice-issued.v3",
            serializer.Serialize(deferredInvoice),
            TransportMessageMetadata.Create("fiscal.invoice-issued.v3"),
            TimeSpan.FromMilliseconds(60));

        await Task.Delay(220);
        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();

        handlerState.Accepted.Should().HaveCount(4);
        var migratedV1 = handlerState.Accepted.Single(x => x.InvoiceId == idV1);
        migratedV1.NetAmount.Should().Be(1234.5678m);
        migratedV1.TaxAmount.Should().Be(decimal.Round(1234.5678m * 0.18m, 4, MidpointRounding.ToEven));
        migratedV1.Currency.Should().Be("DOP");

        // Invalid invoice rejected immediately on attempt 1 (zero retry storm) and routed to DLQ once
        handlerState.ValidationAttempts.Should().Be(1);
        dlqMessages.Should().ContainSingle().Which.ReasonCode.Should().Be("Invoice.InvalidAmount");
    }

    private sealed class CapturingDlq : IDeadLetterQueue
    {
        private readonly ConcurrentBag<DeadLetterReason> _reasons;
        public CapturingDlq(ConcurrentBag<DeadLetterReason> reasons) => _reasons = reasons;

        public ValueTask<EricksonLopez.Result.Result> ForwardToDeadLetterAsync<TMessage>(
            TMessage message,
            DeadLetterReason reason,
            MessageContext? context = null,
            CancellationToken cancellationToken = default) where TMessage : notnull
        {
            _reasons.Add(reason);
            return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
        }

        public ValueTask<EricksonLopez.Result.Result> ForwardRawToDeadLetterAsync(
            ReadOnlyMemory<byte> rawPayload,
            DeadLetterReason reason,
            TransportMessageMetadata? metadata = null,
            CancellationToken cancellationToken = default)
        {
            _reasons.Add(reason);
            return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
        }
    }

    private sealed class FlakyDlq : IDeadLetterQueue
    {
        public readonly ConcurrentDictionary<string, DeadLetterReason> ConfirmedDlq = new(StringComparer.Ordinal);
        private int _calls;

        public ValueTask<EricksonLopez.Result.Result> ForwardToDeadLetterAsync<TMessage>(
            TMessage message,
            DeadLetterReason reason,
            MessageContext? context = null,
            CancellationToken cancellationToken = default) where TMessage : notnull =>
            ForwardRawToDeadLetterAsync(ReadOnlyMemory<byte>.Empty, reason, context?.Metadata, cancellationToken);

        public ValueTask<EricksonLopez.Result.Result> ForwardRawToDeadLetterAsync(
            ReadOnlyMemory<byte> rawPayload,
            DeadLetterReason reason,
            TransportMessageMetadata? metadata = null,
            CancellationToken cancellationToken = default)
        {
            // Fail on first DLQ write to verify INV-03 (NackRequeue instead of silent message drop!)
            if (Interlocked.Increment(ref _calls) == 1)
            {
                throw new TimeoutException("Simulated DLQ storage timeout");
            }

            if (metadata is not null)
            {
                ConfirmedDlq[metadata.MessageId] = reason;
            }

            return ValueTask.FromResult(EricksonLopez.Result.Result.Success());
        }
    }

    private sealed class ChaosPaymentState
    {
        public volatile bool DownstreamHealthy;
        public readonly ConcurrentDictionary<string, decimal> ProcessedPayments = new(StringComparer.Ordinal);
    }

    private sealed class ChaosPaymentHandler : IMessageHandler<PaymentAuthorizedMessage>
    {
        private readonly ChaosPaymentState _state;
        public ChaosPaymentHandler(ChaosPaymentState state) => _state = state;

        public ValueTask<Result> HandleAsync(PaymentAuthorizedMessage message, MessageContext context, CancellationToken cancellationToken = default)
        {
            if (message.IsPoison)
            {
                return ValueTask.FromResult(Result.Failure(Error.Validation("Payment.FraudRejected", "Permanent fraud block")));
            }

            if (!_state.DownstreamHealthy)
            {
                return ValueTask.FromResult(Result.Failure(Error.Failure("Gateway.Down", "Downstream payment processor unreachable")));
            }

            _state.ProcessedPayments[context.Metadata.MessageId] = message.Amount;
            return ValueTask.FromResult(Result.Success());
        }
    }

    [Fact]
    public async Task LabC_FinancialProcessingUnderChaosCircuitBreakerAndIntermittentDlqFailure_Conserves100PercentOfMessagesWithoutDestructiveDlqDrain()
    {
        // Covers Enterprise Lab C + INV-03 + INV-04 + ELM-ADV-039 + ELM-ADV-045
        var state = new ChaosPaymentState { DownstreamHealthy = false };
        var flakyDlq = new FlakyDlq();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton<IJsonTypeInfoResolver>(EnterpriseLabsJsonContext.Default);
        services.AddSingleton(state);
        services.AddSingleton<IDeadLetterQueue>(flakyDlq);

        services.AddMessaging(opts =>
        {
            opts.AddExceptionHandling();
            opts.AddCircuitBreaker(cb =>
            {
                cb.FailureThreshold = 5;
                cb.BreakDuration = TimeSpan.FromMilliseconds(150);
                cb.SamplingDuration = TimeSpan.FromSeconds(10);
                cb.FailureFilter = err => err.Type != EricksonLopez.Result.ErrorType.Validation;
            });
            opts.AddHandlerTimeout(TimeSpan.FromSeconds(2));
            opts.ConfigureConsumer(c =>
            {
                c.MaxConcurrency = 4;
                c.ShouldDeadLetter = err => err.Type == EricksonLopez.Result.ErrorType.Validation;
            });
        });
        services.AddMessageHandler<PaymentAuthorizedMessage, ChaosPaymentHandler>();

        await using var sp = services.BuildServiceProvider();
        var consumer = sp.GetRequiredService<IMessageConsumer>();
        var publisher = sp.GetRequiredService<IMessagePublisher>();

        await consumer.StartAsync();

        // Publish 200 legitimate payments + 2 permanent poison payments while downstream is completely DOWN (CircuitBreaker opens!)
        const int legitCount = 200;
        const int poisonCount = 2;

        for (int i = 0; i < legitCount; i++)
        {
            await publisher.PublishAsync(
                new PaymentAuthorizedMessage(Guid.NewGuid(), 100m + i, IsPoison: false),
                new MessagePublishOptions { MessageId = $"pay-legit-{i}" });
        }

        for (int p = 0; p < poisonCount; p++)
        {
            await publisher.PublishAsync(
                new PaymentAuthorizedMessage(Guid.NewGuid(), 999m, IsPoison: true),
                new MessagePublishOptions { MessageId = $"pay-poison-{p}" });
        }

        // Let CircuitBreaker trip Open while downstream is down; INV-04 guarantees Open circuit NEVER drains legitimate messages to DLQ!
        await Task.Delay(80);
        flakyDlq.ConfirmedDlq.Keys.Should().NotContain(k => k.StartsWith("pay-legit-", StringComparison.Ordinal));

        // Recover downstream gateway -> CircuitBreaker transitions HalfOpen -> Closed, and all requeued messages drain!
        state.DownstreamHealthy = true;

        var deadline = DateTime.UtcNow.AddSeconds(8);
        while (DateTime.UtcNow < deadline &&
               (state.ProcessedPayments.Count < legitCount || flakyDlq.ConfirmedDlq.Count < poisonCount))
        {
            await Task.Delay(50);
        }

        await consumer.StopReceivingAsync();
        await consumer.DrainInFlightMessagesAsync();

        // Exact conservation law: Published (202) == Processed (200) + ConfirmedInDlq (2) + Lost (0)!
        state.ProcessedPayments.Count.Should().Be(legitCount);
        flakyDlq.ConfirmedDlq.Count.Should().Be(poisonCount);
    }

    private sealed class CapturingIdempotencyLogger : Microsoft.Extensions.Logging.ILogger<IdempotencyStoreDeduplicationAdapter>
    {
        public readonly ConcurrentQueue<(Microsoft.Extensions.Logging.LogLevel Level, string Message)> Logs = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(Microsoft.Extensions.Logging.LogLevel logLevel) => true;
        public void Log<TState>(Microsoft.Extensions.Logging.LogLevel logLevel, Microsoft.Extensions.Logging.EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => Logs.Enqueue((logLevel, formatter(state, exception)));
    }

    [Fact]
    public async Task Adapter_GuardClausesTenantUuidV5KeyHashingFallbackClaimsPruningAndDiRegistration_EnforceAllInvariants()
    {
        // ServiceCollection extension registrations forward all 3 service contracts to identical singleton
        var diServices = new ServiceCollection();
        diServices.AddSingleton<IIdempotencyStore>(NSubstitute.Substitute.For<IIdempotencyStore>());
        diServices.AddMessagingIdempotency(o => o.WithScope("erp").WithRetentionBuffer(TimeSpan.FromMinutes(15)));
        using (var diSp = diServices.BuildServiceProvider())
        {
            var concrete = diSp.GetRequiredService<IdempotencyStoreDeduplicationAdapter>();
            diSp.GetRequiredService<IMessageDeduplicationStore>().Should().BeSameAs(concrete);
            diSp.GetRequiredService<IMessageIdempotencyLifecycleStore>().Should().BeSameAs(concrete);
        }

        // Guard clauses & cancellation on lifecycle methods
        var mockStore = NSubstitute.Substitute.For<IIdempotencyStore>();
        var logger = new CapturingIdempotencyLogger();
        var staticTenant = Guid.CreateVersion7();
        using var adapter = new IdempotencyStoreDeduplicationAdapter(
            mockStore,
            Microsoft.Extensions.Options.Options.Create(new MessagingIdempotencyOptions
            {
                TenantId = staticTenant,
                Scope = "   ", // whitespace falls back to DefaultScope
                RetentionBuffer = TimeSpan.FromSeconds(-10), // negative clamped to Zero
                FingerprintProvider = id => $"fp:{id}"
            }),
            logger);

        await ((Func<Task>)(async () => await adapter.TryAcquireClaimAsync("  ", "t1", "h1", TimeSpan.FromSeconds(10)))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await adapter.CompleteClaimAsync("", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await adapter.ReleaseClaimAsync(" ", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();

        using var cancelledCts = new CancellationTokenSource();
        await cancelledCts.CancelAsync();
        await ((Func<Task>)(async () => await adapter.TryAcquireClaimAsync("m1", "t1", "h1", TimeSpan.FromSeconds(10), cancelledCts.Token))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await adapter.CompleteClaimAsync("m1", "t1", "h1", default, cancelledCts.Token))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await adapter.ReleaseClaimAsync("m1", "t1", "h1", default, cancelledCts.Token))).Should().ThrowAsync<OperationCanceledException>();

        // Capture arguments passed to underlying IIdempotencyStore
        Guid lastTenant = Guid.Empty;
        string lastScope = string.Empty;
        string lastKey = string.Empty;
        string lastFp = string.Empty;
        TimeSpan lastLease = default;
        TimeSpan lastRetention = default;
        Guid completedOwner = Guid.Empty;
        int completedVer = 0;
        TimeSpan completedRetention = default;
        Guid failedOwner = Guid.Empty;
        int failedVer = 0;

        mockStore.TryAcquireAsync(
            NSubstitute.Arg.Do<Guid>(g => lastTenant = g),
            NSubstitute.Arg.Do<string>(s => lastScope = s),
            NSubstitute.Arg.Do<IdempotencyKey>(k => lastKey = k.Value),
            NSubstitute.Arg.Do<string>(f => lastFp = f),
            NSubstitute.Arg.Do<TimeSpan>(l => lastLease = l),
            NSubstitute.Arg.Do<TimeSpan>(r => lastRetention = r),
            NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, null, null, null, "fp")));

        mockStore.MarkCompletedAsync(
            NSubstitute.Arg.Any<Guid>(),
            NSubstitute.Arg.Any<string>(),
            NSubstitute.Arg.Any<IdempotencyKey>(),
            NSubstitute.Arg.Do<Guid>(o => completedOwner = o),
            NSubstitute.Arg.Do<int>(v => completedVer = v),
            NSubstitute.Arg.Any<int>(),
            NSubstitute.Arg.Any<IReadOnlyDictionary<string, string[]>>(),
            NSubstitute.Arg.Any<ReadOnlyMemory<byte>>(),
            NSubstitute.Arg.Do<TimeSpan>(r => completedRetention = r),
            NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        mockStore.MarkFailedAsync(
            NSubstitute.Arg.Any<Guid>(),
            NSubstitute.Arg.Any<string>(),
            NSubstitute.Arg.Any<IdempotencyKey>(),
            NSubstitute.Arg.Do<Guid>(o => failedOwner = o),
            NSubstitute.Arg.Do<int>(v => failedVer = v),
            NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        // 1) Null tenant falls back to options.TenantId; null OwnerToken/Version default to Guid.Empty & 1; negative RetentionBuffer clamped so retention == lease
        var exact128Key = new string('k', 128);
        var c1 = await adapter.TryAcquireClaimAsync(exact128Key, tenantId: "   ", handlerScope: null, leaseDuration: TimeSpan.FromSeconds(25));
        c1.Outcome.Should().Be(DeduplicationClaimOutcome.Acquired);
        c1.OwnerToken.Should().Be(Guid.Empty);
        c1.ConcurrencyVersion.Should().Be(1);
        lastTenant.Should().Be(staticTenant);
        lastScope.Should().Be(MessagingIdempotencyOptions.DefaultScope);
        lastKey.Should().Be(exact128Key);
        lastFp.Should().Be($"fp:{exact128Key}");
        lastRetention.Should().Be(TimeSpan.FromSeconds(25));

        // 2) Valid Guid string parsed directly; key length 129 hashed with sha256:; long handlerScope > 128 hashed with prefix clamping
        var explicitGuid = Guid.CreateVersion7();
        var over128Key = new string('x', 129);
        var longHandlerScope = new string('H', 140);
        await adapter.TryAcquireClaimAsync(over128Key, explicitGuid.ToString(), longHandlerScope, TimeSpan.FromSeconds(10));
        lastTenant.Should().Be(explicitGuid);
        lastKey.Should().StartWith("sha256:").And.HaveLength(71);
        lastScope.Length.Should().BeLessThanOrEqualTo(128);
        lastScope.Should().StartWith($"{MessagingIdempotencyOptions.DefaultScope}:");

        // 3) Non-Guid short tenant (<=256 bytes) AND >256-byte tenant derive RFC 9562 UUIDv5 (Version == 5, Variant 1 bits 0x80)
        await adapter.TryAcquireClaimAsync("m-short", "tenant-slug-alpha", "OrderHandler", TimeSpan.FromSeconds(10));
        lastTenant.Version.Should().Be(5);
        (lastTenant.ToByteArray()[8] & 0xC0).Should().Be(0x80);
        lastScope.Should().Be($"{MessagingIdempotencyOptions.DefaultScope}:OrderHandler");

        var hugeTenant = new string('Z', 300); // > 256 UTF-8 bytes exercises rented buffer + ZeroMemory
        await adapter.TryAcquireClaimAsync("m-huge", hugeTenant, "OrderHandler", TimeSpan.FromSeconds(10));
        lastTenant.Version.Should().Be(5);
        (lastTenant.ToByteArray()[8] & 0xC0).Should().Be(0x80);

        // 4) Guard clauses + cancellation guards + CompleteClaimAsync & ReleaseClaimAsync forward claim OwnerToken/Version & RetentionBuffer, falling back to 5m/v1 when RetentionBuffer <= 0 or Version <= 0
        await ((Func<Task>)(async () => await adapter.TryAcquireClaimAsync("  ", "t1", "h1", TimeSpan.FromSeconds(5)))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await adapter.CompleteClaimAsync("  ", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();
        await ((Func<Task>)(async () => await adapter.ReleaseClaimAsync("  ", "t1", "h1", default))).Should().ThrowAsync<ArgumentException>();

        var canceledToken = new CancellationToken(canceled: true);
        await ((Func<Task>)(async () => await adapter.TryAcquireClaimAsync("m-ct", "t1", "h1", TimeSpan.FromSeconds(5), canceledToken))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await adapter.CompleteClaimAsync("m-ct", "t1", "h1", default, canceledToken))).Should().ThrowAsync<OperationCanceledException>();
        await ((Func<Task>)(async () => await adapter.ReleaseClaimAsync("m-ct", "t1", "h1", default, canceledToken))).Should().ThrowAsync<OperationCanceledException>();

        // Legacy TryAcquireAsync with negative RetentionBuffer clamps to TimeSpan.Zero (retention == lease), and legacy ReleaseAsync uses options.TenantId
        (await adapter.TryAcquireAsync("legacy-neg-buf", TimeSpan.FromSeconds(14))).Should().BeTrue();
        lastRetention.Should().Be(TimeSpan.FromSeconds(14));
        Guid releaseTenant = Guid.Empty;
        mockStore.MarkFailedAsync(NSubstitute.Arg.Do<Guid>(g => releaseTenant = g), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));
        await adapter.ReleaseAsync("legacy-neg-buf");
        releaseTenant.Should().Be(staticTenant);
        // Restore MarkFailedAsync capture
        mockStore.MarkFailedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Do<Guid>(o => failedOwner = o), NSubstitute.Arg.Do<int>(v => failedVer = v), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));

        // Zero RetentionBuffer falls back to 5 minutes on CompleteClaimAsync
        using (var zeroBufferAdapter = new IdempotencyStoreDeduplicationAdapter(mockStore, Microsoft.Extensions.Options.Options.Create(new MessagingIdempotencyOptions { RetentionBuffer = TimeSpan.Zero })))
        {
            await zeroBufferAdapter.CompleteClaimAsync("m-zero-buf", "t1", "h1", new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, Guid.NewGuid(), 1));
            completedRetention.Should().Be(TimeSpan.FromMinutes(5));
        }

        var cachedOwner = Guid.NewGuid();
        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, cachedOwner, 7, null, "fp")));

        var acquired7 = await adapter.TryAcquireClaimAsync("m-cached-complete", "t1", "h1", TimeSpan.FromSeconds(42));
        await adapter.CompleteClaimAsync("m-cached-complete", "t1", "h1", acquired7);
        completedOwner.Should().Be(cachedOwner);
        completedVer.Should().Be(7);
        completedRetention.Should().Be(TimeSpan.FromMinutes(5)); // negative RetentionBuffer falls back to 5 minutes

        await adapter.CompleteClaimAsync("m-uncached-complete", "t1", "h1", new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, cachedOwner, 0));
        completedVer.Should().Be(1);
        completedRetention.Should().Be(TimeSpan.FromMinutes(5));

        var acquiredRel = await adapter.TryAcquireClaimAsync("m-cached-release", "t1", "h1", TimeSpan.FromSeconds(20));
        await adapter.ReleaseClaimAsync("m-cached-release", "t1", "h1", acquiredRel);
        failedOwner.Should().Be(cachedOwner);
        failedVer.Should().Be(7);

        await adapter.ReleaseClaimAsync("m-uncached-release", "t1", "h1", new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, cachedOwner, 0));
        failedVer.Should().Be(1);

        // 5) InFlightConflict & CompletedReplay outcomes with both null and explicit OwnerToken/Version
        var conflictOwner = Guid.NewGuid();
        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.InFlightConflict, conflictOwner, 4, null, "fp")));
        var conflictWithVals = await adapter.TryAcquireClaimAsync("m-conflict-vals", null, null, TimeSpan.FromSeconds(10));
        conflictWithVals.Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);
        conflictWithVals.OwnerToken.Should().Be(conflictOwner);
        conflictWithVals.ConcurrencyVersion.Should().Be(4);

        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.InFlightConflict, null, null, null, "fp")));
        var conflict = await adapter.TryAcquireClaimAsync("m-conflict", null, null, TimeSpan.FromSeconds(10));
        conflict.Outcome.Should().Be(DeduplicationClaimOutcome.InFlightConflict);
        conflict.OwnerToken.Should().Be(Guid.Empty);
        conflict.ConcurrencyVersion.Should().Be(0);

        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.CompletedReplay, conflictOwner, 9, null, "fp")));
        var dupWithVals = await adapter.TryAcquireClaimAsync("m-dup-vals", null, null, TimeSpan.FromSeconds(10));
        dupWithVals.Outcome.Should().Be(DeduplicationClaimOutcome.CompletedDuplicate);
        dupWithVals.OwnerToken.Should().Be(conflictOwner);
        dupWithVals.ConcurrencyVersion.Should().Be(9);

        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.CompletedReplay, null, null, null, "fp")));
        var dup = await adapter.TryAcquireClaimAsync("m-dup", null, null, TimeSpan.FromSeconds(10));
        dup.Outcome.Should().Be(DeduplicationClaimOutcome.CompletedDuplicate);
        dup.OwnerToken.Should().Be(Guid.Empty);
        dup.ConcurrencyVersion.Should().Be(0);

        // 6) Store exceptions in CompleteClaimAsync & ReleaseClaimAsync log exact Warning messages, while OperationCanceledException propagates
        mockStore.MarkCompletedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<IReadOnlyDictionary<string, string[]>>(), NSubstitute.Arg.Any<ReadOnlyMemory<byte>>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns<Task<bool>>(_ => throw new InvalidOperationException("Redis down on complete"));
        await adapter.CompleteClaimAsync("m-err-1", "t1", "h1", new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, cachedOwner, 1));

        mockStore.MarkFailedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns<Task<bool>>(_ => throw new InvalidOperationException("Redis down on release"));
        await adapter.ReleaseClaimAsync("m-err-2", "t1", "h1", new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, cachedOwner, 1));
        logger.Logs.Should().Contain(l => l.Message.Contains("Failed to mark idempotency claim completed for message 'm-err-1'", StringComparison.Ordinal));
        logger.Logs.Should().Contain(l => l.Message.Contains("Failed to release idempotency claim for message 'm-err-2'", StringComparison.Ordinal));

        mockStore.MarkCompletedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<IReadOnlyDictionary<string, string[]>>(), NSubstitute.Arg.Any<ReadOnlyMemory<byte>>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns<Task<bool>>(_ => throw new OperationCanceledException());
        await ((Func<Task>)(async () => await adapter.CompleteClaimAsync("m-oce-1", "t1", "h1", default))).Should().ThrowAsync<OperationCanceledException>();

        mockStore.MarkFailedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<CancellationToken>())
            .Returns<Task<bool>>(_ => throw new OperationCanceledException());
        await ((Func<Task>)(async () => await adapter.ReleaseClaimAsync("m-oce-2", "t1", "h1", default))).Should().ThrowAsync<OperationCanceledException>();

        // 7) Positive RetentionBuffer on CompleteClaimAsync + exact 128-char combined scope boundary + >10,000 expired claims pruning on legacy TryAcquireAsync + DI RemoveAll + Dispose idempotency
        var diServices2 = new ServiceCollection();
        diServices2.AddSingleton(Substitute.For<IMessageDeduplicationStore>());
        diServices2.AddSingleton(Substitute.For<IMessageIdempotencyLifecycleStore>());
        diServices2.AddSingleton(new IdempotencyStoreDeduplicationAdapter(mockStore));
        diServices2.AddSingleton(mockStore);
        diServices2.AddMessagingIdempotency(o => o.RetentionBuffer = TimeSpan.FromMinutes(12));
        diServices2.Count(d => d.ServiceType == typeof(IMessageDeduplicationStore)).Should().Be(1);
        diServices2.Count(d => d.ServiceType == typeof(IMessageIdempotencyLifecycleStore)).Should().Be(1);
        diServices2.Count(d => d.ServiceType == typeof(IdempotencyStoreDeduplicationAdapter)).Should().Be(1);

        var posBufferAdapter = new IdempotencyStoreDeduplicationAdapter(mockStore, Microsoft.Extensions.Options.Options.Create(new MessagingIdempotencyOptions
        {
            Scope = new string('S', 80),
            RetentionBuffer = TimeSpan.FromMinutes(10)
        }));
        mockStore.MarkCompletedAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<int>(), NSubstitute.Arg.Any<IReadOnlyDictionary<string, string[]>>(), NSubstitute.Arg.Any<ReadOnlyMemory<byte>>(), NSubstitute.Arg.Do<TimeSpan>(r => completedRetention = r), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(true));
        await posBufferAdapter.CompleteClaimAsync("m-pos-buf", null, new string('H', 47), new DeduplicationClaim(DeduplicationClaimOutcome.Acquired, cachedOwner, 2)); // 80 + 1 + 47 == 128 exact!
        completedRetention.Should().Be(TimeSpan.FromMinutes(10));

        mockStore.TryAcquireAsync(NSubstitute.Arg.Any<Guid>(), NSubstitute.Arg.Do<string>(s => lastScope = s), NSubstitute.Arg.Any<IdempotencyKey>(), NSubstitute.Arg.Any<string>(), NSubstitute.Arg.Any<TimeSpan>(), NSubstitute.Arg.Do<TimeSpan>(r => lastRetention = r), NSubstitute.Arg.Any<CancellationToken>())
            .Returns(Task.FromResult(new IdempotencyClaimResult(ClaimResultStatus.AcquiredNew, cachedOwner, 2, null, "fp")));
        await posBufferAdapter.TryAcquireClaimAsync("m-exact-128", null, new string('H', 47), TimeSpan.FromSeconds(5));
        lastScope.Should().NotContain(":" + new string('a', 10)).And.HaveLength(128).And.EndWith(new string('H', 47));

        var claimsField = typeof(IdempotencyStoreDeduplicationAdapter).GetField("_activeClaims", BindingFlags.NonPublic | BindingFlags.Instance)!;
        var rawDict = (System.Collections.ICollection)claimsField.GetValue(posBufferAdapter)!;

        // Below 10,000 entries, PruneExpiredClaims must NOT run yet
        await posBufferAdapter.TryAcquireAsync("legacy-prune-first", TimeSpan.FromMilliseconds(-10));
        rawDict.Count.Should().Be(1);

        for (int i = 0; i <= 10_002; i++)
        {
            await posBufferAdapter.TryAcquireAsync($"legacy-prune-{i}", TimeSpan.FromMilliseconds(-10));
        }
        rawDict.Count.Should().BeLessThan(100, "PruneExpiredClaims must remove expired entries once _activeClaims exceeds 10,000");

        await posBufferAdapter.TryAcquireAsync("unexpired-before-dispose", TimeSpan.FromMinutes(5));
        rawDict.Count.Should().BeGreaterThan(0);

        await posBufferAdapter.TryAcquireClaimAsync("m-over-128", null, new string('H', 60), TimeSpan.FromMilliseconds(-10));
        lastTenant.Should().Be(Guid.Empty);
        lastScope.Length.Should().Be(128);
        lastRetention.Should().Be(TimeSpan.FromMinutes(10) - TimeSpan.FromMilliseconds(10));
        posBufferAdapter.Dispose();
        rawDict.Count.Should().Be(0, "first Dispose must clear _activeClaims");
        await posBufferAdapter.TryAcquireAsync("added-after-dispose", TimeSpan.FromMinutes(5));
        posBufferAdapter.Dispose();
        rawDict.Count.Should().Be(1, "second Dispose must return early when already disposed");
    }
}
