# Level 11: Comprehensive Public API Coverage Gate & Internals

## Overview
Level 11 exercises all remaining public overloads, adapters, header guards, diagnostic redactors, lifecycle claim stores, readiness probes, and low-level dispatcher internals of `EricksonLopez.Messaging` to achieve 100.00% AST and semantic API coverage.

---

## 1. Scheduled Deferral & Readiness (`IDeferableMessageTransport`, `ITransportReadinessCheck`)

```csharp
await using var transport = new InMemoryMessageTransport(Options.Create(new InMemoryTransportOptions
{
    ChannelCapacity = 1000,
    MaxDeliveryAttempts = 3
}));

HealthCheckResult readiness = await transport.CheckReadinessAsync();
var metadata = TransportMessageMetadata.Create("orders.delayed");

Result deferResult = await transport.DeferRawAsync(
    destination: "orders.delayed",
    payload: new byte[] { 1, 2, 3 },
    metadata: metadata,
    delay: TimeSpan.FromMilliseconds(20),
    cancellationToken: cancellationToken);
```

---

## 2. Header Anti-Spoofing & Secret Redaction (`ReservedMessageHeaders`, `SecretRedactor`)

```csharp
bool isReserved = ReservedMessageHeaders.IsReserved("traceparent"); // true
var sanitized = ReservedMessageHeaders.SanitizeAndSnapshot(new Dictionary<string, string>
{
    ["message-id"] = "spoofed",
    ["x-tenant-tier"] = "enterprise"
});

string clean = SecretRedactor.Sanitize("Host=amqp://admin:topsecret@broker:5672;Password=abc123");
```

---

## 3. Idempotency & Claim Lifecycle (`InMemoryMessageDeduplicationStore` & `IdempotencyStoreDeduplicationAdapter`)

```csharp
using var dedupStore = new InMemoryMessageDeduplicationStore(maxCapacity: 1024, timeProvider: TimeProvider.System);
bool acquired = await dedupStore.TryAcquireAsync("msg-001", TimeSpan.FromMinutes(1));
await dedupStore.ReleaseAsync("msg-001");

var backingStore = new ShowcaseIdempotencyStore();
using var adapter = new IdempotencyStoreDeduplicationAdapter(
    backingStore,
    new MessagingIdempotencyOptions()
        .WithScope("showcase.idempotency")
        .WithRetentionBuffer(TimeSpan.FromMinutes(5)));

DeduplicationClaim claim = await adapter.TryAcquireClaimAsync(
    "adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
// DeduplicationClaimOutcome.Acquired
DeduplicationClaim inFlight = await adapter.TryAcquireClaimAsync(
    "adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
// DeduplicationClaimOutcome.InFlightConflict
await adapter.CompleteClaimAsync("adapter-claim-1", "tenant-a", "OrderHandler", claim);
DeduplicationClaim completedDup = await adapter.TryAcquireClaimAsync(
    "adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
// DeduplicationClaimOutcome.CompletedDuplicate
```

---

## 4. Pre-Compiled Middleware Chains, Known Type Registry, Consumer Options & Batch Dispatch

```csharp
var pipeline = new MiddlewarePipeline();
MessageExecutionDelegate chain = pipeline.BuildChain((ctx, ct) => ValueTask.FromResult(Result.Success()));
var chainResult = await chain(mockContext, CancellationToken.None);

var dispatcher = new DefaultMessageDispatcher(serializer);
dispatcher.RegisterHandler<PingMessage, PingHandler>("sample.ping.direct");
bool known = dispatcher.IsKnownMessageType("sample.ping.direct");

var consumerOptions = new MessageConsumerOptions
{
    UnhandledFailureAckResult = TransportAckResult.NackRequeue,
    NonRetryableFailureAckResult = TransportAckResult.Ack,
    ShouldDeadLetter = err => err.Code != "Transient.RetryOnly",
    CustomDeadLetterAckResult = TransportAckResult.Ack,
    MaxConcurrency = 4,
    PrefetchCount = 16
};

var batchResult = await dispatcher.DispatchBatchAsync(batchItems, scope.ServiceProvider, CancellationToken.None);
```
