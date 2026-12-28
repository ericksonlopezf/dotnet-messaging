# API Reference — EricksonLopez.Messaging

This reference documents the public API surface of the `EricksonLopez.Messaging` ecosystem using the standardized 12-section Microsoft Learn engineering specification. All signatures, parameter bounds, failure contracts, and compiled examples match [`docs/showcase/api-inventory.md`](showcase/api-inventory.md) and `.NET 10 (net10.0)` / `.NET Standard 2.0` source contracts.

---

## `EricksonLopez.Messaging.Contracts.IMessagePublisher.PublishAsync<TMessage>`

### 1. Signature
```csharp
ValueTask<Result> PublishAsync<TMessage>(
    TMessage message,
    MessagePublishOptions? options = null,
    CancellationToken cancellationToken = default) where TMessage : notnull;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `message` | `TMessage` | Immutable message contract implementing `IMessage`. | Non-null (`ArgumentNullException`); `TMessage : notnull`. | Required |
| `options` | `MessagePublishOptions?` | Optional metadata, destination override, tenant, partition key, schema version, and custom headers. | Reserved headers in `Headers` are stripped by `ReservedMessageHeaders`. | `null` |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token checked before serialization and transport handoff. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask<Result>`: Returns `Result.Success()` when serialized and accepted by the active `IMessageTransport`; returns `Result.Failure(Error)` on serialization failure (`Messaging.SerializationFailed`) or transport rejection without throwing exceptions for operational failures.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: Throws `ArgumentNullException` when `message` is `null`; throws `OperationCanceledException` when `cancellationToken` is canceled before completion.
- **Expected Functional Errors**: Returns `Result.Failure(Error.Validation("Messaging.SerializationFailed", ...))` when a type is missing from `IJsonTypeInfoResolver`, or `Result.Failure(...)` from the underlying `IMessageTransport`.

### 5. Remarks
Resolves destination from `options?.Destination`, falling back to `MessageTypeCache<TMessage>.TypeName` (`[MessageType]`). Partition keys are resolved via registered `IPartitionKeyResolver` implementations or `[PartitionKey]` properties. Reserved system headers in `options?.Headers` are stripped by `ReservedMessageHeaders.SanitizeAndSnapshot`. Thread-safe across concurrent singleton calls; Native AOT safe when `TMessage` is registered in `JsonSerializerContext`.

### 6. Basic Example
```csharp
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static async Task<Result> PublishPingAsync(IMessagePublisher publisher)
{
    return await publisher.PublishAsync(new PingMessage("hello"));
}
```

### 7. Advanced Example
```csharp
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static async Task<Result> PublishTenantOrderAsync(
    IMessagePublisher publisher,
    CancellationToken cancellationToken)
{
    var options = new MessagePublishOptions
    {
        MessageId = Guid.CreateVersion7().ToString("N"),
        CorrelationId = "corr-order-101",
        CausationId = "cmd-checkout",
        TenantId = "tenant-acme",
        PartitionKey = "EU-WEST",
        SchemaVersion = 2,
        Headers = new Dictionary<string, string> { ["X-Origin"] = "checkout-api" }
    };

    var evt = new OrderPlacedEventV2(Guid.NewGuid(), "ORD-101", 250.00m, "EUR", "Web");
    return await publisher.PublishAsync(evt, options, cancellationToken);
}
```

### 8. Best Practices
- Always annotate `TMessage` with `[MessageType("domain.event.v1")]` and register it in `ShowcaseJsonContext` or `GeneratedMessagingJsonSerializerContext`.
- Create a fresh `MessagePublishOptions` instance per publish call; never share mutable option instances across concurrent threads.

### 9. Performance Profile
`0 B` `Task` allocation when the transport completes synchronously via `ValueTask<Result>`. Type-name lookup (`MessageTypeCache<T>.TypeName`) is cached statically (~0.75 ns, `0 B` allocation).

### 10. Common Errors
- **`Messaging.SerializationFailed`**: Caused by omitting `IJsonTypeInfoResolver` registration in DI. Register `AddGeneratedMessagingHandlers()` or add `[JsonSerializable(typeof(TMessage))]` to your `JsonSerializerContext`.

### 11. When to Use
Use `PublishAsync<TMessage>` for 1:N event broadcasting where zero or more subscribers observe the occurrence.

### 12. When NOT to Use
Do not use `PublishAsync` for 1:1 point-to-point commands targeting an explicit queue (use `SendAsync`), or for large sequences of identical message types (use `PublishBatchAsync`).

---

## `EricksonLopez.Messaging.Contracts.IMessagePublisher.SendAsync<TMessage>`

### 1. Signature
```csharp
ValueTask<Result> SendAsync<TMessage>(
    TMessage message,
    string destination,
    MessageSendOptions? options = null,
    CancellationToken cancellationToken = default) where TMessage : notnull;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `message` | `TMessage` | Command payload instance. | Non-null (`ArgumentNullException`); `TMessage : notnull`. | Required |
| `destination` | `string` | Target queue or endpoint name. | Non-null, non-whitespace (`ArgumentException`). | Required |
| `options` | `MessageSendOptions?` | Optional metadata overrides (`MessageId`, `CorrelationId`, `CausationId`, `TenantId`, `PartitionKey`, `SchemaVersion`, `Headers`). | Reserved headers in `Headers` are stripped automatically. | `null` |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask<Result>`: Indicates transport acceptance (`Result.Success()`) or failure (`Result.Failure(Error)`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` if `message` is `null`; `ArgumentException` if `destination` is `null` or whitespace.
- **Expected Functional Errors**: `Messaging.SerializationFailed` or transport-level `Error`.

### 5. Remarks
Enforces explicit destination addressing for command semantics (1:1). Preserves W3C `traceparent` from `Activity.Current?.Id` and sanitizes custom headers via `ReservedMessageHeaders`.

### 6. Basic Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static Task<Result> SendPaymentAsync(IMessagePublisher publisher)
{
    var command = new ProcessPaymentCommand(Guid.NewGuid(), "ORD-101", 99.50m, "USD");
    return publisher.SendAsync(command, "payments.process.v1").AsTask();
}
```

### 7. Advanced Example
```csharp
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static async Task<Result> SendShardedPaymentAsync(
    IMessagePublisher publisher,
    CancellationToken cancellationToken)
{
    var options = new MessageSendOptions
    {
        CorrelationId = "corr-pay-01",
        TenantId = "tenant-acme",
        PartitionKey = "shard-1",
        Headers = new Dictionary<string, string> { ["X-Trace"] = "pay-01" }
    };

    var command = new ProcessPaymentCommand(Guid.NewGuid(), "ORD-102", 420.00m, "EUR");
    return await publisher.SendAsync(command, "payments.process.v1", options, cancellationToken);
}
```

### 8. Best Practices
- Name command destinations explicitly (`<bounded-context>.<action>.v1`) to decouple producer routing from consumer CLR type names.

### 9. Performance Profile
Single-allocation UTF-8 payload serialization plus `ValueTask<Result>` return; zero reflection on hot path.

### 10. Common Errors
- Passing empty/whitespace `destination` throws `ArgumentException`. Ensure queue names are validated at startup.

### 11. When to Use
Use `SendAsync<TMessage>` when dispatching point-to-point commands to a specific worker queue.

### 12. When NOT to Use
Do not use `SendAsync` for domain event broadcasting to multiple decoupled subscribers (use `PublishAsync`).

---

## `EricksonLopez.Messaging.Contracts.IMessagePublisher.PublishBatchAsync<TMessage>`

### 1. Signature
```csharp
ValueTask<Result> PublishBatchAsync<TMessage>(
    IEnumerable<TMessage> messages,
    MessagePublishOptions? options = null,
    CancellationToken cancellationToken = default) where TMessage : notnull;
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `messages` | `IEnumerable<TMessage>` | Sequence of message payloads to publish as a batch. | Non-null (`ArgumentNullException`); empty sequence skips transport I/O. | Required |
| `options` | `MessagePublishOptions?` | Shared destination, tenant, correlation, and header overrides applied to the batch. | Reserved headers in `Headers` are sanitized. | `null` |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token checked across batch serialization and transmission. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask<Result>`: `Result.Success()` when all messages in the batch are accepted; `Result.Failure(Error)` on serialization or transport failure.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` if `messages` is `null`.
- **Expected Functional Errors**: Serialization or transport errors returned via `Result.Failure`.

### 5. Remarks
Delegates to `IBatchMessageTransport.PublishBatchRawAsync` when supported by the active transport (`InMemoryMessageTransport`, `AzureServiceBusMessageTransport`, `AwsSqsMessageTransport`, `InMemoryTestHarness`), or falls back sequentially to `PublishRawAsync`.

### 6. Basic Example
```csharp
using System.Collections.Generic;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static async Task<Result> PublishInventoryBatchAsync(IMessagePublisher publisher)
{
    var items = new List<InventoryItemUpdatedEvent>
    {
        new("SKU-001", 100, 29.99m),
        new("SKU-002", 50, 49.99m)
    };

    return await publisher.PublishBatchAsync(items);
}
```

### 7. Advanced Example
```csharp
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public static async Task<Result> PublishTenantBatchAsync(
    IMessagePublisher publisher,
    IEnumerable<InventoryItemUpdatedEvent> items,
    CancellationToken cancellationToken)
{
    var options = new MessagePublishOptions
    {
        TenantId = "tenant-acme",
        Headers = new Dictionary<string, string> { ["X-Batch-Source"] = "erp-sync" }
    };

    return await publisher.PublishBatchAsync(items, options, cancellationToken);
}
```

### 8. Best Practices
- Chunk batches into 100–500 messages (or <= 10 for AWS SQS native batch limits) to respect broker frame size limits.

### 9. Performance Profile
Amortizes network roundtrips and channel writes across N items; skips transport I/O entirely when `messages` is empty.

### 10. Common Errors
- Assuming cross-message transactional atomicity across all brokers when a batch contains invalid payloads.

### 11. When to Use
Use `PublishBatchAsync` for high-throughput bulk synchronization or event ingestion loops.

### 12. When NOT to Use
Do not use for single-message interactive flows (use `PublishAsync`) or point-to-point command batches (use `SendBatchAsync`).

---

## `EricksonLopez.Messaging.Contracts.IMessageHandler<in TMessage>.HandleAsync`

### 1. Signature
```csharp
ValueTask<Result> HandleAsync(
    TMessage message,
    MessageContext context,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `message` | `TMessage` | Deserialized (and optionally upcasted) strongly-typed message payload. | Validated contract type matching registered handler. | Required |
| `context` | `MessageContext` | Scoped ambient context exposing `Metadata`, `ServiceProvider`, `CancellationToken`, and `Items`. | Non-null; must not be accessed after pooling return (`ObjectDisposedException`). | Required |
| `cancellationToken` | `CancellationToken` | Linked token honoring both host shutdown and `HandlerTimeoutMiddleware` deadlines. | Observe cooperatively during async I/O (`OperationCanceledException`). | `default` |

### 3. Returns
`ValueTask<Result>`: `Result.Success()` triggers `TransportAckResult.Ack`; `Result.Failure(Error)` drives retry, DLQ routing, or `NackRequeue`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `OperationCanceledException` when `cancellationToken` fires.
- **Expected Functional Errors**: Domain rejections must be returned as `Result.Failure(Error.Validation(...))` or `Result.Failure(Error.Failure(...))` rather than thrown (`ELMSG010`).

### 5. Remarks
Roslyn Analyzers enforce `Scoped` registration (`ELMSG004`), non-blocking async code (`ELMSG008`), and `ValueTask<Result>` return signature (`ELMSG010`).

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public sealed class SimplePingHandler : IMessageHandler<PingMessage>
{
    public ValueTask<Result> HandleAsync(
        PingMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        return ValueTask.FromResult(Result.Success());
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Result;

public sealed class CustomerValidationHandler : IMessageHandler<ValidateCustomerMessage>
{
    public async ValueTask<Result> HandleAsync(
        ValidateCustomerMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        if (message.CustomerId == Guid.Empty || string.IsNullOrWhiteSpace(message.Email))
        {
            return Result.Failure(Error.Validation(
                "Customer.InvalidData",
                "CustomerId cannot be empty and Email must be provided."));
        }

        await Task.Yield();
        return Result.Success();
    }
}
```

### 8. Best Practices
- Always forward `cancellationToken` to async database, HTTP, and I/O calls.
- Return `ErrorType.Validation` or `ErrorType.NotFound` for permanent domain rejections so `NonRetryableFailureAckResult` or `IDeadLetterQueue` handles them cleanly.

### 9. Performance Profile
`0 B` async state machine allocation on synchronous completion (`ValueTask.FromResult(Result.Success())`).

### 10. Common Errors
- Blocking with `.Result` or `.Wait()` causes `ELMSG008` build errors and thread-pool starvation.
- Registering as `Singleton` or `Transient` triggers `ELMSG004` compile-time error.

### 11. When to Use
Use `IMessageHandler<TMessage>` for all distributed command and message consumers.

### 12. When NOT to Use
Do not use for in-process request/response queries (use `EricksonLopez.Mediator`) or direct `IEvent` handlers without CloudEvents adaptation (use `IEventHandler<TEvent>`).

---

## `EricksonLopez.Messaging.Contracts.IMessageConsumer` (`StartAsync`, `StopReceivingAsync`, `DrainInFlightMessagesAsync`)

### 1. Signature
```csharp
ValueTask StartAsync(CancellationToken cancellationToken = default);
ValueTask StopReceivingAsync();
ValueTask DrainInFlightMessagesAsync(CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `cancellationToken` | `CancellationToken` | Bounds startup subscription or graceful drain wait time. | Throws `OperationCanceledException` if expired before drain completes. | `default` |

### 3. Returns
`ValueTask`: Completes when subscriptions are established (`StartAsync`), ingress acceptance is halted (`StopReceivingAsync`), or `_inFlightCount == 0` (`DrainInFlightMessagesAsync`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `StartAsync` throws `InvalidOperationException` if any transport `SubscribeAsync` fails (fail-closed startup). `DrainInFlightMessagesAsync` throws `OperationCanceledException` if the shutdown deadline token expires before in-flight handlers finish.
- **Expected Functional Errors**: None (lifecycle contract).

### 5. Remarks
Orchestrated automatically by `MessagingConsumerHostedService` (`BackgroundService`). `MessageConsumer` uses `System.Threading.Lock` and atomic `Interlocked` in-flight counters for lock-free hot-path tracking.

### 6. Basic Example
```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;

public static async Task CycleConsumerAsync(IMessageConsumer consumer, CancellationToken ct)
{
    await consumer.StartAsync(ct);
    await consumer.StopReceivingAsync();
    await consumer.DrainInFlightMessagesAsync(ct);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Dispatch;

public static async Task GracefulDrainWithTimeoutAsync(MessageConsumer consumer)
{
    using var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
    await consumer.StopReceivingAsync();
    await consumer.DrainInFlightMessagesAsync(drainCts.Token);
    await consumer.DisposeAsync();
}
```

### 8. Best Practices
- Always invoke `StopReceivingAsync()` before `DrainInFlightMessagesAsync()` so newly delivered broker frames are immediately `NackRequeue`d instead of enlarging the drain set.

### 9. Performance Profile
`InFlightCount` reads via `Volatile.Read`; drain signaling allocates a `TaskCompletionSource` only when `inFlightCount > 0` during shutdown.

### 10. Common Errors
- Calling `DrainInFlightMessagesAsync()` with an already-expired `CancellationToken` aborts draining prematurely.

### 11. When to Use
Use via `MessagingConsumerHostedService` in Generic Host workers, or manually in custom worker runtimes.

### 12. When NOT to Use
Do not call `StartAsync` directly when `MessagingConsumerHostedService` is already registered via `AddMessaging()` unless managing an isolated `MessageConsumer` instance.

---

## `EricksonLopez.Messaging.Contracts.IMessageIdempotencyLifecycleStore` & `EricksonLopez.Messaging.Idempotency.IdempotencyStoreDeduplicationAdapter`

### 1. Signature
```csharp
ValueTask<DeduplicationClaim> TryAcquireClaimAsync(
    string messageId,
    string? tenantId,
    string? handlerScope,
    TimeSpan leaseDuration,
    CancellationToken cancellationToken = default);

ValueTask CompleteClaimAsync(
    string messageId,
    string? tenantId,
    string? handlerScope,
    DeduplicationClaim claim,
    CancellationToken cancellationToken = default);

ValueTask ReleaseClaimAsync(
    string messageId,
    string? tenantId,
    string? handlerScope,
    DeduplicationClaim claim,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `messageId` | `string` | Unique message identifier. | Non-null, non-whitespace (`ArgumentException`). | Required |
| `tenantId` | `string?` | Optional tenant isolation identifier from `TransportMessageMetadata.TenantId`. | Isolated via deterministic RFC 9562 v5 `Guid` mapping in adapter. | `null` |
| `handlerScope` | `string?` | Logical consumer/handler scope separating multi-subscriber side effects. | Scopes claims independently per handler when non-null. | `null` |
| `leaseDuration` | `TimeSpan` | Maximum in-flight lease duration before a crashed worker's lease becomes reclaimable. | Positive duration (`> TimeSpan.Zero`). | Required |
| `claim` | `DeduplicationClaim` | Fencing claim (`Outcome`, `OwnerToken`, `ConcurrencyVersion`) returned by `TryAcquireClaimAsync`. | Must match active `OwnerToken` / `ConcurrencyVersion` for completion or release. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask<DeduplicationClaim>` (for `TryAcquireClaimAsync`) or `ValueTask` (for completion/release). Outcome is `Acquired`, `CompletedDuplicate`, or `InFlightConflict`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentException` when `messageId` is null/whitespace; `ObjectDisposedException` on disposed `InMemoryMessageDeduplicationStore`.
- **Expected Functional Errors**: Conflicts and duplicates are returned as `DeduplicationClaimOutcome` values rather than exceptions.

### 5. Remarks
`IdempotencyStoreDeduplicationAdapter` maps arbitrary string `tenantId` values to deterministic RFC 9562 v5 `Guid` values and hashes `messageId` keys > 128 chars with SHA-256 so persistent `IIdempotencyStore` implementations stay bounded.

### 6. Basic Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;

public static async Task RunSimpleDedupAsync()
{
    using var store = new InMemoryMessageDeduplicationStore();
    if (await store.TryAcquireAsync("msg-100", TimeSpan.FromMinutes(5)))
    {
        await store.ReleaseAsync("msg-100");
    }
}
```

### 7. Advanced Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Idempotency;
using EricksonLopez.Messaging.Showcase.Support;

public static async Task RunFencedLifecycleAsync()
{
    var backing = new ShowcaseIdempotencyStore();
    using var adapter = new IdempotencyStoreDeduplicationAdapter(
        backing,
        new MessagingIdempotencyOptions()
            .WithScope("orders.dedup")
            .WithRetentionBuffer(TimeSpan.FromMinutes(10)));

    var claim = await adapter.TryAcquireClaimAsync("msg-200", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(2));
    if (claim.Outcome == DeduplicationClaimOutcome.Acquired)
    {
        await adapter.CompleteClaimAsync("msg-200", "tenant-a", "OrderHandler", claim);
    }
}
```

### 8. Best Practices
- Enable `RejectInFlightDuplicates = true` on `MessageDeduplicationOptions` when using `IMessageIdempotencyLifecycleStore` in multi-instance clusters.

### 9. Performance Profile
`InMemoryMessageDeduplicationStore` uses `System.Threading.Lock` + LRU `LinkedList<string>` (`O(1)` lookup and eviction, capped at `MaxCapacity`).

### 10. Common Errors
- Using `InMemoryMessageDeduplicationStore` across multiple Kubernetes replicas where a shared distributed `IIdempotencyStore` (`IdempotencyStoreDeduplicationAdapter`) is required.

### 11. When to Use
Use whenever at-least-once broker redeliveries must produce effectively-once handler side effects.

### 12. When NOT to Use
Do not use when handlers are naturally idempotent upserts where deduplication overhead is unnecessary.

---

## `EricksonLopez.Messaging.Contracts.ReservedMessageHeaders` (`IsReserved`, `SanitizeAndSnapshot`)

### 1. Signature
```csharp
public static bool IsReserved(string? headerName);
public static IReadOnlyDictionary<string, string>? SanitizeAndSnapshot(IReadOnlyDictionary<string, string>? headers);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `headerName` | `string?` | Header key to inspect (case-insensitive). | Null/whitespace safely returns `false`. | Required |
| `headers` | `IReadOnlyDictionary<string, string>?` | Caller-supplied custom header dictionary to sanitize and defensively copy. | Reserved keys are stripped; returns `null` when empty after sanitization. | Required |

### 3. Returns
`bool` for `IsReserved`; immutable `IReadOnlyDictionary<string, string>?` (or `null` if input is null/empty or all keys were reserved) for `SanitizeAndSnapshot`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: None (`null` and whitespace inputs are handled safely).
- **Expected Functional Errors**: None.

### 5. Remarks
Protects canonical system envelope headers (`message-id`, `message-type`, `correlation-id`, `causation-id`, `tenant-id`, `traceparent`, `tracestate`, `partition-key`, `content-type`, `schema-version`, `message-timestamp`, `_elm_headers`) from spoofing via user header dictionaries.

### 6. Basic Example
```csharp
using EricksonLopez.Messaging.Contracts;

bool reserved = ReservedMessageHeaders.IsReserved("traceparent"); // true
bool custom = ReservedMessageHeaders.IsReserved("x-custom-tag");  // false
```

### 7. Advanced Example
```csharp
using System.Collections.Generic;
using EricksonLopez.Messaging.Contracts;

var raw = new Dictionary<string, string>
{
    ["message-id"] = "spoofed-id",
    ["x-region"] = "eu-west-1"
};
var safeSnapshot = ReservedMessageHeaders.SanitizeAndSnapshot(raw);
```

### 8. Best Practices
- Rely on `TransportMessageMetadata.Create` or `MessagePublishOptions.Headers`, which automatically sanitize custom headers.

### 9. Performance Profile
`O(1)` lookup against a case-insensitive `HashSet<string>`; allocates a snapshot dictionary only when non-reserved headers are present.

### 10. Common Errors
- Passing `message-id` or `tenant-id` inside `MessagePublishOptions.Headers` expecting it to override envelope fields—use the dedicated typed properties on `MessagePublishOptions` instead.

### 11. When to Use
Use when building custom transports or envelope adapters that accept external user headers.

### 12. When NOT to Use
Do not duplicate reserved header lists manually in transport drivers; call `ReservedMessageHeaders.IsReserved` directly.

---

## `EricksonLopez.Messaging.Diagnostics.SecretRedactor.Sanitize`

### 1. Signature
```csharp
public static string Sanitize(string? message);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `message` | `string?` | Diagnostic message or exception string to scrub before logging or dead-lettering. | Null/empty safely returns `string.Empty`. | Required |

### 3. Returns
`string`: Scrubbed string with URI credentials and key-value secrets (`Password`, `SharedAccessKey`, `AccountKey`, `SecretAccessKey`, `Pwd`, `ApiKey`, `Token`, `sasl.password`) replaced by `[REDACTED]`, or `string.Empty` if `message` is null/empty.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: None.
- **Expected Functional Errors**: None.

### 5. Remarks
Uses compile-time `[GeneratedRegex]` with `RegexOptions.CultureInvariant` for Native AOT compatibility and zero runtime regex compilation.

### 6. Basic Example
```csharp
using EricksonLopez.Messaging.Diagnostics;

string safe = SecretRedactor.Sanitize("amqp://admin:p@ssw0rd@broker:5672");
// Result: "amqp://admin:[REDACTED]@broker:5672"
```

### 7. Advanced Example
```csharp
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;

var sanitized = SecretRedactor.Sanitize("Endpoint=sb://ns.servicebus.windows.net/;SharedAccessKey=secretValue==");
var reason = new DeadLetterReason("TRANSPORT_ERROR", sanitized, OccurredAtUtc: System.DateTimeOffset.UtcNow);
```

### 8. Best Practices
- Always pass third-party broker exception messages through `SecretRedactor.Sanitize` before writing to logs, metrics, or `DeadLetterReason`.

### 9. Performance Profile
Uses source-generated regex state machines with minimal allocation when no secret matches.

### 10. Common Errors
- Logging raw `ex.Message` from broker SDKs that embed connection strings or SAS tokens.

### 11. When to Use
Use at every diagnostic, logging, and dead-letter boundary handling external transport exceptions.

### 12. When NOT to Use
Never use `SecretRedactor.Sanitize` on user-facing structured data payloads where valid field values might contain literal keywords.

---

## `EricksonLopez.Messaging.Dispatch.DefaultMessageDispatcher` (`RegisterHandler`, `IsKnownMessageType`, `DispatchAsync`, `DispatchBatchAsync`)

### 1. Signature
```csharp
public void RegisterHandler<TMessage, THandler>(string typeName)
    where TMessage : notnull
    where THandler : notnull, IMessageHandler<TMessage>;

public bool IsKnownMessageType(string? messageType);

public ValueTask<Result> DispatchAsync(
    string messageType,
    ReadOnlyMemory<byte> payload,
    TransportMessageMetadata metadata,
    IServiceProvider serviceProvider,
    CancellationToken cancellationToken = default);

public ValueTask<Result> DispatchBatchAsync(
    IEnumerable<MessageDispatchItem> items,
    IServiceProvider serviceProvider,
    CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `typeName` / `messageType` | `string` / `string?` | Wire message type identifier. | `typeName` and `DispatchAsync`'s `messageType` must be non-null, non-whitespace (`ArgumentException`). | Required |
| `payload` | `ReadOnlyMemory<byte>` | Serialized message payload bytes. | Decoded against registered `IJsonTypeInfoResolver` or `IMessageSerializer`. | Required |
| `metadata` | `TransportMessageMetadata` | Envelope metadata. | Non-null (`ArgumentNullException`). | Required |
| `serviceProvider` | `IServiceProvider` | Scoped service provider for resolving handlers and middleware dependencies. | Non-null (`ArgumentNullException`). | Required |
| `items` | `IEnumerable<MessageDispatchItem>` | Batch of items to dispatch. | Non-null (`ArgumentNullException`). | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`bool` for `IsKnownMessageType`; `ValueTask<Result>` for `DispatchAsync` and `DispatchBatchAsync`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentException` for blank `typeName`/`messageType`; `ArgumentNullException` for null `metadata`, `serviceProvider`, or `items`; `OperationCanceledException` on cancellation.
- **Expected Functional Errors**: `Messaging.HandlerNotFound`, `Messaging.DeserializationFailed`, `Messaging.UpcastCycleDetected`, `Messaging.UpcastingNotConfigured`, `Messaging.HandlerUnhandledException`, `Messaging.DispatchFailed`, `Messaging.BatchPartialFailure`.

### 5. Remarks
Supports multi-handler fan-out per `typeName` (creating isolated `IServiceScope` per binding when > 1 handler is registered), `ObjectPool<MessageContext>` recycling, value-type `MessageContext<TMessage>` zero-boxing fast path, and cycle-guarded upcasting (`MaxUpcastHops = 10`).

### 6. Basic Example
```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;

public static async Task DispatchDirectAsync(IServiceProvider sp)
{
    var serializer = new NativeAotJsonSerializer(ShowcaseJsonContext.Default);
    var dispatcher = new DefaultMessageDispatcher(serializer);
    dispatcher.RegisterHandler<PingMessage, PingHandler>("ping.v1");

    var payload = serializer.Serialize(new PingMessage("direct"));
    var meta = TransportMessageMetadata.Create("ping.v1");
    var result = await dispatcher.DispatchAsync("ping.v1", payload, meta, sp, CancellationToken.None);
}
```

### 7. Advanced Example
```csharp
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase;
using EricksonLopez.Messaging.Showcase.Contracts;

public static async Task DispatchBatchSampleAsync(
    DefaultMessageDispatcher dispatcher,
    NativeAotJsonSerializer serializer,
    IServiceProvider scopedProvider)
{
    if (!dispatcher.IsKnownMessageType("ping.v1"))
    {
        return;
    }

    var items = new List<MessageDispatchItem>
    {
        new("ping.v1", serializer.Serialize(new PingMessage("b1")), TransportMessageMetadata.Create("ping.v1")),
        new("ping.v1", serializer.Serialize(new PingMessage("b2")), TransportMessageMetadata.Create("ping.v1"))
    };

    var result = await dispatcher.DispatchBatchAsync(items, scopedProvider, CancellationToken.None);
}
```

### 8. Best Practices
- Enable `options.EnableMessageContextPooling()` for high-throughput services to cut per-message allocations.

### 9. Performance Profile
`~635 ns` unpooled / `~791 ns` pooled with default 3-middleware chain (`0 B` pipeline delegate overhead).

### 10. Common Errors
- Registering an `IMessageUpcaster` without calling `options.AddUpcasting()` returns `Messaging.UpcastingNotConfigured`.

### 11. When to Use
Resolved automatically via `IMessageDispatcher` by `MessageConsumer`, or directly in custom transport adapters and tests.

### 12. When NOT to Use
Do not resolve `DefaultMessageDispatcher` directly from application business services to bypass `IMessagePublisher`.

---

## `EricksonLopez.Messaging.Serialization.NativeAotJsonSerializer`

### 1. Signature
```csharp
public NativeAotJsonSerializer();
public NativeAotJsonSerializer(IJsonTypeInfoResolver resolver);
public NativeAotJsonSerializer(IJsonTypeInfoResolver? resolver, IOptions<JsonSerializerOptions>? options);
public NativeAotJsonSerializer(IEnumerable<IJsonTypeInfoResolver>? resolvers, IOptions<JsonSerializerOptions>? options);
public NativeAotJsonSerializer(JsonSerializerOptions? options);

public string ContentType { get; }
public ReadOnlyMemory<byte> Serialize<T>(T message) where T : notnull;
public void Serialize<T>(T message, IBufferWriter<byte> writer) where T : notnull;
public T Deserialize<T>(ReadOnlyMemory<byte> bytes);
public object Deserialize(ReadOnlyMemory<byte> bytes, Type messageType);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `resolver` / `resolvers` | `IJsonTypeInfoResolver?` / `IEnumerable<IJsonTypeInfoResolver>?` | Source-generated `JsonSerializerContext` resolver(s) combined ahead of `MessagingJsonContext.Default`. | No reflection fallback (`DefaultJsonTypeInfoResolver` is excluded). | `null` (`MessagingJsonContext.Default` only) |
| `options` | `JsonSerializerOptions?` / `IOptions<JsonSerializerOptions>?` | Serializer options; cloned defensively when mutating `TypeInfoResolver`. | Preserves immutability of caller's `JsonSerializerOptions`. | `null` |
| `message` | `T` | Message payload to encode. | Non-null (`ArgumentNullException`); `T : notnull`. | Required |
| `writer` | `IBufferWriter<byte>` | Buffer writer for zero-copy UTF-8 JSON output. | Non-null (`ArgumentNullException`). | Required |
| `bytes` | `ReadOnlyMemory<byte>` | UTF-8 JSON payload bytes. | Must be valid JSON matching `T` or `messageType`. | Required |
| `messageType` | `Type` | Target CLR contract type. | Non-null (`ArgumentNullException`); must exist in configured resolvers. | Required |

### 3. Returns
UTF-8 `ReadOnlyMemory<byte>` (`Serialize<T>`), `void` (`Serialize<T, IBufferWriter<byte>>`), or deserialized instance (`Deserialize<T>` / `Deserialize`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` on null arguments; `NotSupportedException` if `T` or `messageType` is missing from configured `IJsonTypeInfoResolver`s; `JsonException` on malformed JSON.
- **Expected Functional Errors**: Wrapped into `Result.Failure` when invoked by `MessagePublisher` or `DefaultMessageDispatcher`.

### 5. Remarks
Contains zero reflection fallback (`DefaultJsonTypeInfoResolver` intentionally omitted per `BC-006`). Supports `JsonTypeInfoResolver.Combine(...)` across multiple modular `JsonSerializerContext`s.

### 6. Basic Example
```csharp
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase;
using EricksonLopez.Messaging.Showcase.Contracts;

var serializer = new NativeAotJsonSerializer(ShowcaseJsonContext.Default);
var bytes = serializer.Serialize(new PingMessage("hello"));
var decoded = serializer.Deserialize<PingMessage>(bytes);
```

### 7. Advanced Example
```csharp
using System.Buffers;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase;
using EricksonLopez.Messaging.Showcase.Contracts;

var options = new JsonSerializerOptions
{
    PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    TypeInfoResolver = JsonTypeInfoResolver.Combine(ShowcaseJsonContext.Default, MessagingJsonContext.Default)
};
var serializer = new NativeAotJsonSerializer(options);
var writer = new ArrayBufferWriter<byte>();
serializer.Serialize(new PingMessage("pooled"), writer);
var obj = serializer.Deserialize(writer.WrittenMemory, typeof(PingMessage));
```

### 8. Best Practices
- Register every custom `JsonSerializerContext` as `IJsonTypeInfoResolver` in DI or pass `AddGeneratedMessagingHandlers()`.

### 9. Performance Profile
`~112 ns` / `96 B` for `Serialize<T>`; `IBufferWriter<byte>` overload eliminates intermediate `byte[]` allocation using pooled `Utf8JsonWriter`.

### 10. Common Errors
- Calling `new NativeAotJsonSerializer()` with no resolvers and attempting to serialize custom types not in `MessagingJsonContext`.

### 11. When to Use
Default serializer for all Native AOT and JSON messaging workloads.

### 12. When NOT to Use
Do not use when binary wire formats (Protobuf / MessagePack) are required; implement `IMessageSerializer` instead.

---

## `EricksonLopez.Messaging.Transport.ITransportReadinessCheck.CheckReadinessAsync` & `EricksonLopez.Messaging.HealthChecks.MessagingHealthCheck`

### 1. Signature
```csharp
ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default);
Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `context` | `HealthCheckContext` | ASP.NET Core health check registration context (inspects `"live"` / `"liveness"` / `"ready"` / `"readiness"` tags when `Mode == Auto`). | Non-null when invoked by ASP.NET Core health check runner. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask<HealthCheckResult>` / `Task<HealthCheckResult>` (`Healthy`, `Degraded`, or `Unhealthy`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `OperationCanceledException` when canceled.
- **Expected Functional Errors**: Readiness probe exceptions inside `MessagingHealthCheck` are caught and returned as `HealthCheckResult.Unhealthy(...)`.

### 5. Remarks
Implemented across `InMemoryMessageTransport`, `InMemoryTestHarness`, `RabbitMqMessageTransport`, `KafkaMessageTransport`, `AzureServiceBusMessageTransport`, and `AwsSqsMessageTransport`. Configured via `AddMessagingHealthCheck`, `AddMessagingLivenessCheck`, and `AddMessagingReadinessCheck`.

### 6. Basic Example
```csharp
using System.Threading.Tasks;
using EricksonLopez.Messaging.Transport.InMemory;

await using var transport = new InMemoryMessageTransport();
var result = await transport.CheckReadinessAsync();
```

### 7. Advanced Example
```csharp
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.HealthChecks;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

var services = new ServiceCollection();
services.AddMessaging();
services.AddMessagingLivenessCheck(o => o.RequirePublisher = true);
services.AddMessagingReadinessCheck(o => o.ValidateTransportReadiness = true);
using var sp = services.BuildServiceProvider();
var check = sp.GetRequiredService<IHealthCheck>();
var status = await check.CheckHealthAsync(new HealthCheckContext());
```

### 8. Best Practices
- Separate `/health/live` (`AddMessagingLivenessCheck`) from `/health/ready` (`AddMessagingReadinessCheck`) in Kubernetes so transient broker disconnects fail readiness without restarting pods.

### 9. Performance Profile
In-memory, Azure Service Bus, and AWS SQS readiness checks complete synchronously (`0 B` async task allocation).

### 10. Common Errors
- Using `AddMessagingHealthCheck()` with default `Auto` mode for both liveness and readiness without tag conventions.

### 11. When to Use
Use in all containerized services exposing HTTP or host health probes.

### 12. When NOT to Use
Do not call `RabbitMqMessageTransport.CheckReadinessAsync()` in tight polling loops; rely on health check caching intervals.

---

## `EricksonLopez.Messaging.Events.MessagingEventPublisher` & `CloudEventMessageHandlerAdapter<TEvent>`

### 1. Signature
```csharp
public ValueTask PublishAsync<TEvent>(TEvent eventInstance, CancellationToken cancellationToken = default) where TEvent : IEvent;
public ValueTask PublishEnvelopeAsync<TEvent>(IEventEnvelope<TEvent> envelope, CancellationToken cancellationToken = default) where TEvent : IEvent;
public ValueTask PublishCloudEventAsync<TEvent>(CloudEvent<TEvent> cloudEvent, CancellationToken cancellationToken = default) where TEvent : IEvent;
public ValueTask<Result> HandleAsync(CloudEvent<TEvent> message, MessageContext context, CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `eventInstance` | `TEvent` | Domain/integration event implementing `IEvent`. | Non-null (`ArgumentNullException`); `TEvent : IEvent`. | Required |
| `envelope` | `IEventEnvelope<TEvent>` | Event envelope carrying metadata and payload. | Non-null (`ArgumentNullException`). | Required |
| `cloudEvent` | `CloudEvent<TEvent>` | CNCF CloudEvents v1.0.2 envelope. | Non-null (`ArgumentNullException`). | Required |
| `message` / `context` | `CloudEvent<TEvent>` / `MessageContext` | Inbound CloudEvent message and dispatch context for `CloudEventMessageHandlerAdapter<TEvent>`. | Non-null (`ArgumentNullException`). | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`ValueTask` (on `MessagingEventPublisher`) or `ValueTask<Result>` (on `CloudEventMessageHandlerAdapter<TEvent>`).

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` on null arguments; `InvalidOperationException` when publishing fails and `MessagingEventsOptions.ThrowOnFailure` is `true`.
- **Expected Functional Errors**: `CloudEventMessageHandlerAdapter<TEvent>` returns `Result.Failure(Error.NotFound("Messaging.Events.HandlerNotFound", ...))` if neither `IEnvelopeEventHandler<TEvent>` nor `IEventHandler<TEvent>` is registered.

### 5. Remarks
Supports both structured CloudEvents envelopes (`UseCloudEventsEnvelope = true`) and binary-mode `ce-*` header propagation (`PropagateCloudEventsHeaders = true`). Registered via `AddMessagingEventPublisher`, `AddMessagingCloudEventHandler<,>`, and `AddMessagingCloudEventEnvelopeHandler<,>`.

### 6. Basic Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Showcase.Contracts;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddMessaging();
services.AddMessagingEventPublisher(o => o.ThrowOnFailure = false);
```

### 7. Advanced Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging.Events;
using EricksonLopez.Messaging.Showcase.Contracts;

public static async Task RelayCloudEventAsync(MessagingEventPublisher publisher)
{
    var evt = new OrderShippedDomainEvent(EventId.New(), DateTimeOffset.UtcNow, Guid.NewGuid(), "TRK-1");
    await publisher.PublishEnvelopeAsync(new EventEnvelope<OrderShippedDomainEvent>(evt));
    var ce = new CloudEvent<OrderShippedDomainEvent>(evt.Id.Value.ToString("N"), new Uri("urn:app:orders"), "orders.shipped.v1", evt);
    await publisher.PublishCloudEventAsync(ce);
}
```

### 8. Best Practices
- Register `CloudEvent<TEvent>` and `TEvent` in your `JsonSerializerContext` when `UseCloudEventsEnvelope = true`.

### 9. Performance Profile
Zero-reflection event descriptor lookup via `StaticEventTypeRegistry`; records failures on `messaging.events.publish_failed`.

### 10. Common Errors
- Enabling `UseCloudEventsEnvelope = true` without adding `[JsonSerializable(typeof(CloudEvent<TEvent>))]` to `JsonSerializerContext`.

### 11. When to Use
Use when bridging domain events from `EricksonLopez.Events` onto distributed brokers or interoperating via CNCF CloudEvents v1.0.

### 12. When NOT to Use
Do not use when publishing pure `IMessage` commands directly (inject `IMessagePublisher` instead).

---

## `EricksonLopez.Messaging.Testing.InMemoryTestHarness`

### 1. Signature
```csharp
public PublishedMessageList PublishedMessages { get; }
public ConsumedMessageList ConsumedMessages { get; }
public ValueTask<HealthCheckResult> CheckReadinessAsync(CancellationToken cancellationToken = default);
public ValueTask<Result> PublishRawAsync(string destination, ReadOnlyMemory<byte> payload, TransportMessageMetadata metadata, CancellationToken cancellationToken = default);
public ValueTask<Result> PublishBatchRawAsync(string destination, IReadOnlyList<(ReadOnlyMemory<byte> Payload, TransportMessageMetadata Metadata)> batch, CancellationToken cancellationToken = default);
public ValueTask<Result> SubscribeAsync(string destination, Func<ReadOnlyMemory<byte>, TransportMessageMetadata, CancellationToken, ValueTask<TransportAckResult>> messageHandler, TransportSubscriptionOptions options, CancellationToken cancellationToken = default);
public ValueTask<bool> WaitUntilPublishedAsync(string messageType, TimeSpan timeout, CancellationToken cancellationToken = default);
public ValueTask<bool> WaitUntilConsumedAsync(string messageType, TimeSpan timeout, CancellationToken cancellationToken = default);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `destination` | `string` | Queue/topic name. | Non-null (`ArgumentNullException`). | Required |
| `payload` / `batch` | `ReadOnlyMemory<byte>` / `IReadOnlyList<...>` | Raw payload bytes and metadata. | Non-null (`ArgumentNullException` for `batch`). | Required |
| `metadata` | `TransportMessageMetadata` | Message metadata. | Non-null (`ArgumentNullException`). | Required |
| `messageHandler` | `Func<..., ValueTask<TransportAckResult>>` | Subscriber callback invoked per delivered message. | Non-null (`ArgumentNullException`). | Required |
| `options` | `TransportSubscriptionOptions` | Subscription options. | Non-null (`ArgumentNullException`). | Required |
| `messageType` / `timeout` | `string` / `TimeSpan` | Message type identifier and async waiter timeout. | Non-negative `timeout`. | Required |
| `cancellationToken` | `CancellationToken` | Cooperative cancellation token. | Throws `OperationCanceledException` when canceled. | `default` |

### 3. Returns
`PublishedMessageList`, `ConsumedMessageList`, `ValueTask<HealthCheckResult>`, `ValueTask<Result>`, or `ValueTask<bool>`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` on null `destination`, `metadata`, `batch`, `messageHandler`, or `options`; `OperationCanceledException` when canceled.
- **Expected Functional Errors**: None (always returns `Result.Success()`).

### 5. Remarks
Supports both publish-then-subscribe replay (deduplicated per `MessageId` per destination) and subscribe-then-publish live delivery. Uses `TaskCompletionSource` notifications for deterministic test assertions without `Task.Delay`.

### 6. Basic Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Testing;

await using var harness = new InMemoryTestHarness();
await harness.PublishRawAsync("ping.v1", new byte[] { 0x7B, 0x7D }, TransportMessageMetadata.Create("ping.v1"));
bool published = await harness.WaitUntilPublishedAsync("ping.v1", TimeSpan.FromMilliseconds(100));
```

### 7. Advanced Example
```csharp
using System;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Testing;
using EricksonLopez.Messaging.Transport;

await using var harness = new InMemoryTestHarness();
await harness.SubscribeAsync("ping.v1", (_, _, _) => ValueTask.FromResult(TransportAckResult.Ack), new TransportSubscriptionOptions());
await harness.PublishRawAsync("ping.v1", new byte[] { 0x7B, 0x7D }, TransportMessageMetadata.Create("ping.v1"));
bool consumed = await harness.WaitUntilConsumedAsync("ping.v1", TimeSpan.FromMilliseconds(100));
bool ok = harness.ConsumedMessages.AnySucceeded("ping.v1");
```

### 8. Best Practices
- Always await `WaitUntilPublishedAsync` / `WaitUntilConsumedAsync` instead of `Task.Delay` in unit/integration tests.

### 9. Performance Profile
Thread-safe in-memory `ConcurrentQueue` + `Lock` with zero socket/broker I/O.

### 10. Common Errors
- Using `Task.Delay` instead of `WaitUntilConsumedAsync`, causing flaky CI failures under load.

### 11. When to Use
Use in all unit and integration tests verifying publishing, handler consumption, and ack outcomes.

### 12. When NOT to Use
Never register `InMemoryTestHarness` as the production `IMessageTransport`.

---

## `EricksonLopez.Messaging.Generators.MessagingIncrementalGenerator` & `EricksonLopez.Messaging.Analyzers`

### 1. Signature
```csharp
// Emitted at compile time by MessagingIncrementalGenerator:
internal static class GeneratedMessagingServiceCollectionExtensions
{
    internal static IServiceCollection AddGeneratedMessagingHandlers(this IServiceCollection services);
}
internal sealed partial class GeneratedMessagingJsonSerializerContext : JsonSerializerContext, IJsonTypeInfoResolver;
internal sealed class GeneratedMessagingPartitionKeyResolver : IPartitionKeyResolver;

// Enforced at compile time by DiagnosticDescriptors and 5 DiagnosticAnalyzers:
// - MessageTypeAttributeAnalyzer (ELMSG002)
// - InvalidHandlerLifetimeAnalyzer (ELMSG004)
// - DomainBoundaryAnalyzer (ELMSG005)
// - HandlerAsyncAnalyzer (ELMSG008)
// - HandlerMustReturnResultAnalyzer (ELMSG010)
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `services` | `IServiceCollection` | Target DI container receiving generated `IJsonTypeInfoResolver`, `IPartitionKeyResolver`, and Scoped `AddMessageHandler<T, H>()` calls. | Non-null (`ArgumentNullException`). | Required |

### 3. Returns
`IServiceCollection` from `AddGeneratedMessagingHandlers()`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: None at generation time.
- **Expected Compile-Time Diagnostics**: `ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, and `ELMSG010` are reported as `DiagnosticSeverity.Error`.

### 5. Remarks
Both Roslyn components target `netstandard2.0` and must be referenced with `OutputItemType="Analyzer" ReferenceOutputAssembly="false"`. `MessagingIncrementalGenerator` discovers both local and referenced non-framework contracts implementing `IMessage` or `IEvent`.

### 6. Basic Example
```csharp
using EricksonLopez.Messaging;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddMessaging();
services.AddGeneratedMessagingHandlers();
```

### 7. Advanced Example
```csharp
using System;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Generated;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;

var serializer = new NativeAotJsonSerializer(GeneratedMessagingJsonSerializerContext.Default);
var msg = new PartitionedOrderMessage(Guid.NewGuid(), "EU-WEST");
var bytes = serializer.Serialize(msg);
IPartitionKeyResolver resolver = new GeneratedMessagingPartitionKeyResolver();
string? key = resolver.Resolve(msg);
```

### 8. Best Practices
- Wire both `EricksonLopez.Messaging.Generators` and `EricksonLopez.Messaging.Analyzers` in every service project consuming `EricksonLopez.Messaging`.

### 9. Performance Profile
Zero runtime assembly scanning (`ADR-013`) and zero runtime reflection (`ADR-007`); all metadata is pre-baked at build time.

### 10. Common Errors
- Referencing `Messaging.Generators` without `OutputItemType="Analyzer"` prevents source emission (`AddGeneratedMessagingHandlers` not found).

### 11. When to Use
Use in every Native AOT and production microservice project.

### 12. When NOT to Use
Do not use `AddGeneratedMessagingHandlers()` if you intentionally want selective/manual subset handler registration via `AddMessageHandler<T, H>()` while still keeping `GeneratedMessagingJsonSerializerContext.Default` as `IJsonTypeInfoResolver`.

---

## Broker Transport Drivers (`RabbitMQ`, `Kafka`, `AzureServiceBus`, `AwsSqs`)

### 1. Signature
```csharp
// Extension classes:
// - RabbitMqMessagingServiceCollectionExtensions
// - KafkaMessagingServiceCollectionExtensions
// - AzureServiceBusMessagingServiceCollectionExtensions
// - AwsSqsMessagingServiceCollectionExtensions

public static IServiceCollection AddRabbitMqMessagingTransport(this IServiceCollection services, Action<RabbitMqTransportOptions>? configure = null);
public static IServiceCollection AddKafkaMessagingTransport(this IServiceCollection services, Action<KafkaTransportOptions>? configure = null);
public static IServiceCollection AddAzureServiceBusMessagingTransport(this IServiceCollection services, Action<AzureServiceBusTransportOptions>? configure = null);
public static IServiceCollection AddAwsSqsMessagingTransport(this IServiceCollection services, Action<AwsSqsTransportOptions>? configure = null);
```

### 2. Parameters
| Parameter | Type | Description | Invariants / Constraints | Default |
|---|---|---|---|---|
| `services` | `IServiceCollection` | Target DI service collection. | Non-null (`ArgumentNullException`). | Required |
| `configure` | `Action<*Options>?` | Optional configuration callback for the broker-specific options class. | Replaces prior `IMessageTransport` via `RemoveAll` (`BC-012`). | `null` |

### 3. Returns
`IServiceCollection`: Deterministic replacement via `services.RemoveAll<IMessageTransport>()` (`BC-012`), registering the selected driver as singleton `IMessageTransport`, `ITransportReadinessCheck`, and optional `IBatchMessageTransport` / `IDeferableMessageTransport`.

### 4. Exceptions & Failure Contracts
- **Guard Exceptions**: `ArgumentNullException` if `services` is `null`; `AzureServiceBusMessageTransport` throws `InvalidOperationException` if neither `ConnectionString`, `FullyQualifiedNamespace`, nor `ServiceBusClient` is supplied.
- **Expected Functional Errors**: Runtime publish/subscribe errors return `Result.Failure` with `SecretRedactor.Sanitize`-protected descriptions.

### 5. Remarks
`RabbitMQ`, `AzureServiceBus`, and `AwsSqs` are Native AOT compatible (`IsAotCompatible=true`). `Kafka` sets `IsAotCompatible=false` due to `Confluent.Kafka` / `librdkafka` native interop (`BC-007`).

### 6. Basic Example
```csharp
using EricksonLopez.Messaging;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddMessaging();
services.AddRabbitMqMessagingTransport(o => o.HostName = "rabbitmq.internal");
```

### 7. Advanced Example
```csharp
using System;
using EricksonLopez.Messaging;
using Microsoft.Extensions.DependencyInjection;

var services = new ServiceCollection();
services.AddMessaging();
services.AddAzureServiceBusMessagingTransport(o =>
{
    o.ConnectionString = "Endpoint=sb://localhost/;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=mock=";
    o.SubscriptionName = "orders-sub";
    o.UseSessions = true;
    o.MaxAutoLockRenewalDuration = TimeSpan.FromMinutes(10);
});
```

### 8. Best Practices
- Call `Add*MessagingTransport` after `AddMessaging()` (though `RemoveAll<IMessageTransport>()` ensures deterministic replacement in both orders).
- Use `Azure.Identity.DefaultAzureCredential` (`FullyQualifiedNamespace` + `Credential`) or IAM roles in cloud production rather than static connection strings.

### 9. Performance Profile
`RabbitMqMessageTransport` pools AMQP channels; `AzureServiceBusMessageTransport` packs `ServiceBusMessageBatch`; `AwsSqsMessageTransport` batches up to 10 messages via `SendMessageBatch` and processes polls concurrently via `Parallel.ForEachAsync`; `KafkaMessageTransport` tracks monotonic contiguous offsets via `PartitionOffsetTracker`.

### 10. Common Errors
- Registering multiple transports expecting fan-out across brokers: `BC-012` replaces previous `IMessageTransport` registrations so the last one wins.

### 11. When to Use
Use the respective driver matching your production message broker.

### 12. When NOT to Use
Do not register `EricksonLopez.Messaging.Kafka` in projects compiled with `<PublishAot>true</PublishAot>`.
