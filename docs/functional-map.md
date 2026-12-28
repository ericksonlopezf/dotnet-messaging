# Invariant-Driven Functional Map — EricksonLopez.Messaging (Archetype III)

This document defines the end-to-end Archetype III (Async Messaging, Distributed Event Relay & Consumer Pipeline) functional transitions, formal invariant axes, and per-stage contracts for `EricksonLopez.Messaging`, synchronized with [`docs/showcase/functional-map.md`](showcase/functional-map.md) and [`docs/showcase/api-inventory.md`](showcase/api-inventory.md).

---

## 1. Archetype III End-to-End Flow (Mermaid 12)

```mermaid
flowchart TD
    subgraph S1["1. Command and Event Ingress"]
        App["Application Code"] -->|"PublishAsync() / SendAsync() / Batch"| Pub["IMessagePublisher / MessagePublisher"]
        Ev["IEvent / EventEnvelope&lt;TEvent&gt;"] -->|"IEventPublisher.PublishAsync()"| EvPub["MessagingEventPublisher"]
        EvPub -->|"IMessagePublisher.PublishAsync()"| Pub
    end

    subgraph S2["2. Serialization, Sanitization & Partitioning"]
        Pub -->|"Serialize&lt;T&gt;(msg, writer)"| Ser["IMessageSerializer / NativeAotJsonSerializer"]
        Pub -->|"Resolve&lt;T&gt;(message)"| Part["IPartitionKeyResolver / PartitionKeyAttribute"]
        Pub -->|"SanitizeAndSnapshot()"| Meta["TransportMessageMetadata (UUIDv7 + TraceParent)"]
    end

    subgraph S3["3. Outbound Transport Publication"]
        Meta -->|"PublishRawAsync()"| TransOut["IMessageTransport"]
        Meta -->|"PublishBatchRawAsync()"| BatchOut["IBatchMessageTransport"]
        Meta -->|"DeferRawAsync(delay)"| DeferOut["IDeferableMessageTransport"]
        TransOut --> Broker["Broker: InMemory / RabbitMQ / Kafka / Azure SB / AWS SQS"]
        BatchOut --> Broker
        DeferOut --> Broker
    end

    subgraph S4["4. Consumer Subscription & Backpressure"]
        HostSvc["MessagingConsumerHostedService"] -->|"StartAsync()"| Con["MessageConsumer"]
        Broker -->|"SubscribeAsync() callback"| Con
        Con -->|"CheckReadinessAsync()"| Ready["ITransportReadinessCheck"]
    end

    subgraph S5["5. Idempotency & Claim Fencing"]
        Con -->|"TryAcquireClaimAsync(msgId, tenant, scope)"| Idemp["IMessageIdempotencyLifecycleStore"]
        Idemp -->|"CompletedDuplicate"| Skip["Ack & Suppress Duplicate"]
        Idemp -->|"InFlightConflict (RejectInFlightDuplicates)"| Defer["NackRequeue Conflict"]
        Idemp -->|"Acquired (OwnerToken)"| Pipe["MiddlewarePipeline"]
    end

    subgraph S6["6. Russian-Doll Interceptor Pipeline"]
        Pipe --> M1["ExceptionHandlingMiddleware"]
        M1 --> M2["TracingMiddleware"]
        M2 --> M3["LoggingMiddleware"]
        M3 --> M4["MessageDeduplicationMiddleware"]
        M4 --> M5["CircuitBreakerMiddleware"]
        M5 --> M6["RetryMiddleware"]
        M6 --> M7["HandlerTimeoutMiddleware"]
        M7 --> M8["MessageUpcastingMiddleware"]
    end

    subgraph S7["7. Scoped Dispatch & Functional Result"]
        M8 -->|"DispatchAsync()"| Disp["DefaultMessageDispatcher"]
        Disp -->|"CreateScope()"| Scope["IServiceScope"]
        Scope -->|"HandleAsync(msg, ctx, ct)"| Handler["IMessageHandler&lt;TMessage&gt;"]
        Handler -->|"ValueTask&lt;Result&gt;"| Outcome["Result (Success or Error)"]
    end

    subgraph S8["8. Confirmation, DLQ & Graceful Drain"]
        Outcome -->|"Result.IsSuccess"| Ack["TransportAckResult.Ack"]
        Outcome -->|"Transient / Cancelled / Open"| Nack["TransportAckResult.NackRequeue"]
        Outcome -->|"Fatal / Validation + DLQ"| Dlq["IDeadLetterQueue -> DeadLetter"]
        HostSvc -->|"StopReceivingAsync() + DrainInFlightMessagesAsync()"| Drain["Wait inFlight == 0 -> DisposeAsync()"]
    end
```

---

## 2. Five Formal Invariant Axes

### Axis A: Caller Preconditions
1. **Non-Null Contracts & Valid Wire Identifiers**: `IMessagePublisher` rejects `null` messages (`ArgumentNullException`) and null/whitespace destination names (`ArgumentException`). All `IMessage` types must carry `[MessageType("...")]` (`ELMSG002`) with no control characters and unique identifiers within an assembly.
2. **AOT Type Registration Precondition**: `NativeAotJsonSerializer` contains zero runtime reflection fallback (`DefaultJsonTypeInfoResolver` removed in `BC-006`). Callers must register every serialized type in a `JsonSerializerContext` (`ShowcaseJsonContext` or `GeneratedMessagingJsonSerializerContext`) via `IJsonTypeInfoResolver`.
3. **Scoped Handler Registration Precondition**: Handlers must be registered with `Scoped` lifetime (`AddMessageHandler<T, H>()` or `AddGeneratedMessagingHandlers()`); `Singleton` and `Transient` registrations are compile-time errors (`ELMSG004`).
4. **Header Anti-Spoofing Precondition**: User-supplied headers in `MessagePublishOptions.Headers` or `MessageSendOptions.Headers` are filtered through `ReservedMessageHeaders.SanitizeAndSnapshot(...)` so system envelope keys (`message-id`, `message-type`, `correlation-id`, `causation-id`, `tenant-id`, `traceparent`, `tracestate`, `partition-key`, `content-type`, `schema-version`, `message-timestamp`, `_elm_headers`) cannot be spoofed.

### Axis B: Atomicity & Consistency Boundary
1. **In-Memory vs Transactional Outbox Boundary (`ADR-004`, `ADR-011`)**: `EricksonLopez.Messaging` does not open database transactions or provide durable local outbox tables. Persistence atomicity with domain entity mutations is the responsibility of `EricksonLopez.Outbox` before invoking `IMessageTransport`.
2. **Scoped Handler Execution Boundary**: `DefaultMessageDispatcher` creates a fresh `IServiceScope` per message (or per binding in multi-handler pub/sub fan-out), guaranteeing isolated `DbContext`/unit-of-work state per handler invocation.
3. **Claim Fencing Boundary**: `IMessageIdempotencyLifecycleStore` pairs `OwnerToken` (UUIDv7) and `ConcurrencyVersion` inside `DeduplicationClaim`. `CompleteClaimAsync` and `ReleaseClaimAsync` fence transitions against matching owner tokens so expired workers cannot overwrite a newer worker's lease.
4. **Kafka Offset Watermark Boundary**: `PartitionOffsetTracker` commits only monotonically contiguous watermarks (`highestCommittedOffset + 1`), preventing out-of-order concurrent task completions from skipping uncommitted lower offsets.

### Axis C: Failure Model (`Result`/`Error` vs Guard Exceptions)
1. **Guard Exceptions at API Boundaries**: Invalid developer input (`ArgumentNullException`, `ArgumentException`, `ArgumentOutOfRangeException`, `ObjectDisposedException` on pooled `MessageContext`, `InvalidOperationException` on subscription failure or missing Azure Service Bus credentials) fails immediately via standard .NET guard exceptions.
2. **Functional `ValueTask<Result>` on Operational & Domain Paths**: `IMessagePublisher`, `IMessageTransport`, `IMessageDispatcher`, `IMessageMiddleware`, `IDeadLetterQueue`, and `IMessageHandler<T>` return `ValueTask<Result>` (never exceptions for expected business rejections).
3. **Error-to-Ack Translation**:
   - `Result.Success()` -> `TransportAckResult.Ack` (plus `CompleteClaimAsync`).
   - `Messaging.Cancelled`, `Messaging.CircuitBreaker.Open`, `Messaging.Deduplication.InFlightConflict`, or shutdown cancellation -> `TransportAckResult.NackRequeue`.
   - `ErrorType.Validation` / `ErrorType.NotFound` -> routed to `IDeadLetterQueue` if registered (returning `CustomDeadLetterAckResult`, default `Ack`), or mapped to `NonRetryableFailureAckResult` (fallback `UnhandledFailureAckResult`).
   - Unhandled exceptions inside middleware/handlers -> captured by `ExceptionHandlingMiddleware` / `DefaultMessageDispatcher` with `SecretRedactor.Sanitize(...)` applied to descriptions before logging or DLQ forwarding.

### Axis D: Temporal Semantics
1. **Deduplication Lease & Retention TTLs**: `MessageDeduplicationOptions.Expiration` governs in-flight lease duration and completed replay suppression in `InMemoryMessageDeduplicationStore`; `MessagingIdempotencyOptions.RetentionBuffer` extends durable record retention past the lease window in `IdempotencyStoreDeduplicationAdapter`.
2. **Retry Exponential Backoff + Full Jitter**: `RetryMiddleware` computes delay as `Random.Shared.NextDouble() * min(MaxDelay, InitialDelay * 2^attempt)` via `TimeProvider`.
3. **Circuit Breaker Sampling & Break Windows**: `CircuitBreakerOptions.SamplingDuration` bounds the failure observation window; `BreakDuration` governs transition from `Open` to `HalfOpen` via `TimeProvider`.
4. **Handler Timeout Budget**: `HandlerTimeoutMiddleware` links a `TimeProvider`-backed timeout `CancellationTokenSource` (`HandlerTimeoutOptions.Timeout`) into `context.CancellationToken` and restores the original token in `finally`.
5. **Deferred Delivery Delay**: `IDeferableMessageTransport.DeferRawAsync(..., delay, ct)` schedules delayed publication (`TimeProvider` timer in `InMemoryDeferredDeliveryCoordinator`; native `ScheduledEnqueueTime` in `AzureServiceBusMessageTransport`).

### Axis E: Safety & Liveness Guarantees Under Concurrency
1. **Thread-Safe Synchronization (`System.Threading.Lock`)**: All shared mutable state in `DefaultMessageDispatcher`, `MessageConsumer`, `CircuitBreakerMiddleware`, `InMemoryMessageDeduplicationStore`, `PartitionOffsetTracker`, and `InMemoryTestHarness` uses .NET 10 `System.Threading.Lock` or `ConcurrentDictionary`.
2. **Bounded Memory Safety**: `InMemoryMessageDeduplicationStore` enforces bounded LRU eviction (`DefaultMaxCapacity = 100_000`) and periodic timer cleanup; `InMemoryTransportOptions.ChannelCapacity` bounds channel queues with `BoundedChannelFullMode.Wait` backpressure; `ObjectPool<MessageContext>` bounds retained context objects (`maximumRetained = 1024`).
3. **Partitioned Sequential Ordering**: `InMemoryPartitionRouter` hashes `PartitionKey` deterministically to a dedicated channel worker while round-robin balancing unkeyed messages.
4. **Graceful Drain Liveness**: `MessagingConsumerHostedService.StopAsync` invokes `StopReceivingAsync()` then `DrainInFlightMessagesAsync(cancellationToken)`, awaiting `_inFlightCount == 0` via `TaskCompletionSource` before cancelling transport loops.

---

## 3. Per-Transition Contracts

| Stage | Input Type | Responsible Component | Observable Mutation / Side Effect | Output Type |
|---|---|---|---|---|
| 1. Command / Event Ingress | `TMessage` or `TEvent` / `IEventEnvelope<TEvent>` | `MessagePublisher` or `MessagingEventPublisher` | Resolves `[MessageType]`, `DestinationResolver`, optional `CloudEvent<TEvent>` wrapping | `TMessage` + `MessagePublishOptions` |
| 2. Serialization & Partitioning | `TMessage`, `MessagePublishOptions?` | `NativeAotJsonSerializer`, `IPartitionKeyResolver`, `ReservedMessageHeaders` | Encodes UTF-8 JSON without reflection; resolves partition key; strips reserved headers; generates UUIDv7 `MessageId` | `ReadOnlyMemory<byte>` + `TransportMessageMetadata` |
| 3. Outbound Transport Publish | `destination`, `ReadOnlyMemory<byte>`, `TransportMessageMetadata` | `IMessageTransport` / `IBatchMessageTransport` / `IDeferableMessageTransport` | Enqueues into bounded channel or transmits over RabbitMQ / Kafka / Azure SB / AWS SQS | `ValueTask<Result>` |
| 4. Consumer Subscription & Readiness | `destination`, `TransportSubscriptionOptions` | `MessagingConsumerHostedService`, `MessageConsumer`, `ITransportReadinessCheck` | Subscribes worker loops; increments `_inFlightCount`; validates transport readiness | `ValueTask<TransportAckResult>` callback |
| 5. Idempotency Claim Fencing | `MessageId`, `TenantId`, `handlerScope` | `MessageDeduplicationMiddleware`, `IMessageIdempotencyLifecycleStore` | Acquires or detects `CompletedDuplicate` / `InFlightConflict` lease under `OwnerToken` | `DeduplicationClaim` |
| 6. Interceptor Pipeline | `MessageContext`, `MessageExecutionDelegate` | `MiddlewarePipeline` (Tracing, Logging, Exception, Dedup, CB, Retry, Timeout, Upcast) | Starts OTel `Activity`, logs metrics, retries transient errors, upgrades V1 payloads to V2 | `ValueTask<Result>` |
| 7. Scoped Dispatch | `messageType`, `ReadOnlyMemory<byte>`, `TransportMessageMetadata` | `DefaultMessageDispatcher`, `IServiceScopeFactory` | Creates `IServiceScope`, rents/populates `MessageContext`, invokes `IMessageHandler<T>.HandleAsync` | `ValueTask<Result>` |
| 8. Confirmation, DLQ & Drain | `Result`, `DeadLetterReason` | `MessageConsumer`, `IDeadLetterQueue` | Completes/releases dedup claim; forwards to DLQ if configured; returns `Ack` / `NackRequeue` / `DeadLetter`; drains in-flight work | `TransportAckResult` |
