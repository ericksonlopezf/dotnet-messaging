# Migration Guide (v3.0.0) — EricksonLopez.Messaging

This guide covers breaking changes, renamed APIs, ecosystem baseline convergence, and recommended migration paths between versions.

---

## Migrating from 2.0.0 to 3.0.0

Version 3.0.0 aligns the ecosystem with the next major upstream contracts (`EricksonLopez.Result` `4.0.0`, `EricksonLopez.Events.Contracts` `3.0.0`, `EricksonLopez.Events.CloudEvents` `3.0.0`, and `EricksonLopez.Idempotency.Abstractions` `3.0.0`), delivers full CloudEvents v1.0 wire envelope and `Outbox -> Messaging` bridge support (`ADR-057`), introduces the distributed idempotency package (`EricksonLopez.Messaging.Idempotency`), tenant-isolated and handler-scoped deduplication lease lifecycles (`IMessageIdempotencyLifecycleStore`), `ITransportReadinessCheck` across all five transports, `MessageContext` object pooling with scope-return disposal guards, expanded Roslyn analyzer error enforcement (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010`), Native AOT zero-reflection `JsonMetadataServices` code generation, and broker protocol/settlement hardening (`BC-011` through `BC-024`).

### 1. Upstream Ecosystem Baseline Convergence (`BC-016`)
- **`EricksonLopez.Result` `4.0.0`**: Recompile against `4.0.0` (strong-name public key token `3e1904026f6597df`). Update handlers or middleware consuming `Result` / `Error` types to use `4.0.0` contracts.
- **`EricksonLopez.Events.Contracts` `3.0.0` & `EricksonLopez.Events.CloudEvents` `3.0.0`**: `EricksonLopez.Messaging.Events` targets the `3.0.0` event contract surface and adds CloudEvents v1.0 envelope serialization and header mapping.
- **`EricksonLopez.Idempotency.Abstractions` `3.0.0`**: `EricksonLopez.Messaging.Idempotency` depends on `EricksonLopez.Idempotency.Abstractions` `3.0.0`.

### 2. CloudEvents v1.0 & Event Bridge (`EricksonLopez.Messaging.Events`, `ADR-057`)
- **CloudEvents Wire Wrapping**: Enable `options.UseCloudEventsEnvelope = true` and `options.PropagateCloudEventsHeaders = true` in `AddMessagingEventPublisher(...)` to wrap outbound `IEvent` payloads inside `CloudEvent<TEvent>` and emit binary-mode `ce-*` wire headers.
- **Explicit Envelope & CloudEvent Publishing**: Call `MessagingEventPublisher.PublishEnvelopeAsync(...)` or `MessagingEventPublisher.PublishCloudEventAsync(...)` to preserve `EventContext` correlation, causation, trace, schema, and partition metadata across transport boundaries.
- **Inbound CloudEvents Consumption**: Register `services.AddMessagingCloudEventHandler<TEvent, THandler>()` or `services.AddMessagingCloudEventEnvelopeHandler<TEvent, THandler>()` to adapt inbound `CloudEvent<TEvent>` messages back into `EventEnvelope<TEvent>` / `EventContext` and invoke standard domain event handlers.

### 3. Deduplication, Metadata, Context Pooling & Distributed Idempotency (`BC-011`, `BC-019`, `BC-020`, `BC-022`)
- **`InMemoryMessageDeduplicationStore` (`BC-011`, `BC-022`)**: Enforces bounded LRU eviction (`DefaultMaxCapacity = 100_000`) with positive-capacity validation (`ArgumentOutOfRangeException` when `maxCapacity <= 0`) and isolates deduplication claims by `(TenantId, HandlerScope, MessageId)` via `IMessageIdempotencyLifecycleStore`. Set `RejectInFlightDuplicates = true` to return `Messaging.Deduplication.InFlightConflict` (`NackRequeue`) on concurrent in-flight duplicates.
- **`EricksonLopez.Messaging.Idempotency`**: Register `services.AddMessagingIdempotency(...)` alongside `options.AddDeduplication()` to back deduplication with a persistent distributed `IIdempotencyStore`, including `MarkCompletedAsync` durable retention fencing.
- **`TransportMessageMetadata.Create` (`BC-019`)**: Requires `schemaVersion >= 1` (`ArgumentOutOfRangeException` otherwise), strips reserved envelope headers (`ReservedMessageHeaders.SanitizeAndSnapshot`), and defaults `CorrelationId` to `MessageId`.
- **`MessageContext` Pooling (`BC-020`)**: When `EnableMessageContextPooling()` is active, accessing `MessageContext` members after handler scope completion throws `ObjectDisposedException`. Copy required metadata fields before returning from `HandleAsync`.

### 4. Transport Registration, Settlement & Broker Hardening (`BC-012`, `BC-013`, `BC-018`, `BC-023`, `BC-024`)
- **Deterministic Transport Replacement (`BC-012`)**: Calling `AddRabbitMqMessagingTransport`, `AddKafkaMessagingTransport`, `AddAzureServiceBusMessagingTransport`, or `AddAwsSqsMessagingTransport` removes prior `IMessageTransport`, `IBatchMessageTransport`, `IDeferableMessageTransport`, and `ITransportReadinessCheck` descriptors so the latest transport registration deterministically wins.
- **Custom `IDeadLetterQueue` Settlement (`BC-018`)**: When a custom `IDeadLetterQueue` succeeds, `MessageConsumer` returns `MessageConsumerOptions.CustomDeadLetterAckResult` (`TransportAckResult.Ack` by default) so brokers with native DLQs do not double-archive the same message. If `IDeadLetterQueue.ForwardRawToDeadLetterAsync` fails or throws, `MessageConsumer` returns `TransportAckResult.NackRequeue` to prevent silent message loss.
- **`KafkaMessageTransport` (`BC-023`)**: Commits manual offsets on both `TransportAckResult.Ack` and `TransportAckResult.DeadLetter`, and seeks the consumer partition offset back on `TransportAckResult.NackRequeue`.
- **`AwsSqsMessageTransport` (`BC-024`)**: Implements `IBatchMessageTransport` (`SendMessageBatchAsync`), packs overflow custom headers exceeding SQS's 10-attribute ceiling into `_elm_headers`, assigns `"default"` `MessageGroupId` when `PartitionKey` is omitted on `.fifo` queue URLs, and resets `VisibilityTimeout` to `0` on `NackRequeue`.
- **`InMemoryMessageProcessor` (`BC-013`)**: `NackRequeue` clones `Metadata.Headers` and increments `"delivery-count"` and `"x-delivery-count"` after a 100 ms livelock-prevention delay.

### 5. Source Generator Visibility, Roslyn Analyzers & Binary Signatures (`BC-014`, `BC-015`, `BC-017`, `BC-021`)
- **`GeneratedMessagingServiceCollectionExtensions` (`BC-017`)**: Now emitted as `internal static class` inside each consuming project to prevent `CS0121` ambiguous extension method collisions across multi-project solutions.
- **Roslyn Analyzers (`BC-021`)**: `ELMSG002` rejects empty/whitespace/control-char/duplicate `[MessageType]`; `ELMSG004` flags keyed singleton/transient and `ServiceDescriptor` registrations; `ELMSG005` recurses into arrays/generic collections and root `Domain` namespaces; `ELMSG008` flags `struct` handlers, `Task.WaitAll`/`WaitAny`, `Thread.Sleep`, and `ConfiguredTaskAwaitable`; `ELMSG010` checks explicit interface implementations.
- **`DefaultMessageDispatcher` (`BC-014`, `CP0002`)**: Added optional 6th constructor parameter `ObjectPool<MessageContext>? contextPool = null`. Recompile consumers compiled against `2.0.0` or resolve via DI.
- **`MessagingEventPublisher` (`BC-015`, `CP0002`)**: Added optional 3rd constructor parameter `ILogger<MessagingEventPublisher>? logger = null`. Recompile consumers compiled against `2.0.0` or resolve via DI.

---

## Migrating from 1.0.0 to 2.0.0

Version 2.0.0 introduced enterprise message deduplication, dynamic partition routing, and hardening across all transport drivers. It resolved edge cases in consumer failure handling, sliding circuit breakers, and Native AOT trim safety.

### 1. Public Interface Changes
- **`IMessageUpcasterInvoker`**: Added `Type TargetType { get; }`. If you authored a custom implementation of `IMessageUpcasterInvoker`, implement `TargetType => typeof(TDestination)` or inherit from `MessageUpcasterInvoker<TOld, TNew, TUpcaster>`.

### 2. Constructor Signature Binary Changes
The following public constructors had optional parameters added:
- **`DefaultMessageDispatcher`**: Parameter `bindings` changed from `IDictionary<string, HandlerBinding>?` to `IDictionary<string, IReadOnlyList<HandlerBinding>>?` to support multi-handler Pub/Sub dispatch. Parameter `upcasters` was added.
- **`RetryMiddleware`**: Replaced 3-parameter constructor with a 5-parameter constructor accepting `maxDelay` and `shouldRetry`. Use `new RetryMiddleware(new RetryOptions { ... })` or recompile.
- **`MessagePublisher`**: Added `IEnumerable<IPartitionKeyResolver>?`. Recompile or resolve via `IServiceProvider`.
- **`MessageConsumer`**: Added `IOptions<MessageConsumerOptions>?`. Recompile or resolve via `IServiceProvider`.

### 3. Native AOT & Serialization Fallback Removal
- **`NativeAotJsonSerializer`**: Removed `DefaultJsonTypeInfoResolver` reflection fallback to guarantee Native AOT trim-safety. All message contracts must be registered with a source-generated `JsonSerializerContext` (or use `EricksonLopez.Messaging.Generators`). Unregistered POCOs throw `NotSupportedException`.
- **`EricksonLopez.Messaging.Kafka`**: Configured `<IsAotCompatible>false</IsAotCompatible>`. Kafka transport cannot be compiled with `<PublishAot>true</PublishAot>` due to `librdkafka` C-interop constraints.

### 4. Transport & Concurrency Behavior
- **`MessageConsumer` Fault Handling**: Failed message execution routes raw payloads to `IDeadLetterQueue` (returning `TransportAckResult.DeadLetter`) instead of silently acknowledging (`TransportAckResult.Ack`). Shutdown cancellations return `TransportAckResult.NackRequeue`.
- **`AwsSqsMessageTransport`**: Messages received in each poll batch execute concurrently up to `MaxConcurrency` via `Parallel.ForEachAsync`.
- **`InMemoryMessageTransport`**: Messages with a `PartitionKey` are partitioned into dedicated bounded channels to guarantee strict serial ordering per key.

---

## Migrating to 1.0.0

Version 1.0.0 is the inaugural stable release. Projects referencing pre-release packages should perform the following migrations.

### 1. DI Extension Method Renames

| Before (pre-release) | After (1.0.0+) |
|---|---|
| `AddRabbitMqMessaging()` | `AddRabbitMqMessagingTransport()` |
| `AddAzureServiceBusMessaging()` | `AddAzureServiceBusMessagingTransport()` |
| `AddKafkaMessaging()` | `AddKafkaMessagingTransport()` |
| `AddAwsSqsMessaging()` | `AddAwsSqsMessagingTransport()` |

### 2. Transport Options — Removed Properties

- **`RabbitMqTransportOptions`**: `PublisherConfirms`, `ExchangeType`, `Durable`, `AutoDelete`, `Mandatory` removed.
- **`AzureServiceBusTransportOptions`**: `QueueOrTopicName` (use `Destination`), `SubscriptionName`, `MaxConcurrentCalls` (`MaxConcurrency`), `PrefetchCount` moved to `TransportSubscriptionOptions`.
- **`AwsSqsTransportOptions`**: `QueueUrl` (derived from `Region` and destination), `AccessKey`, `SecretKey`, `VisibilityTimeoutSeconds` removed.
- **`KafkaTransportOptions`**: `DefaultTopic` (use `Destination`), `AutoOffsetReset`, `SaslMechanism`, `SecurityProtocol` removed.

### 3. `MessagingEventsOptions` — Removed Property

- Replaced `DefaultDestination` with `DestinationResolver = eventType => $"{eventType.Name.ToLowerInvariant()}.events.v1"`.

### 4. Handler Return Type Enforcement (`ELMSG010`)

Handlers must return `ValueTask<Result>`.

### 5. Upcaster Interface Signature

`IMessageUpcaster<TOld, TNew>.Upcast` is synchronous (`TNew Upcast(TOld old, TransportMessageMetadata metadata)`).

---

## Versioning Policy

Breaking changes are documented in this guide for each major release in accordance with [Semantic Versioning](https://semver.org/spec/v2.0.0.html):
- **Minor (`3.x.0`)**: Backwards-compatible new features.
- **Patch (`3.0.x`)**: Bug fixes.
- **Major (`3.0.0`)**: Breaking API changes and upstream contract upgrades documented above.
