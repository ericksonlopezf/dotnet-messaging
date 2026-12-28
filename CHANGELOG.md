# Changelog

All notable changes to the `EricksonLopez.Messaging` ecosystem are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [3.0.0] - 2026-12-29
### Breaking Changes

- **BC-011: `InMemoryMessageDeduplicationStore` Bounded LRU `MaxCapacity` and Positive-Capacity Constructor Guard**
  - **Component**: `InMemoryMessageDeduplicationStore` (`src/EricksonLopez.Messaging/Middleware/InMemoryMessageDeduplicationStore.cs:21-105`)
  - **Previous State**: Stored deduplication entries in an unbounded dictionary without capacity eviction or positive-capacity constructor validation.
  - **Current State**: Enforces bounded LRU eviction (`DefaultMaxCapacity = 100_000`) and validates `ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxCapacity)` in its constructors.
  - **Impact**: Runtime/Behavioral Breaking. Passing `maxCapacity <= 0` throws `ArgumentOutOfRangeException`, and active deduplication keys exceeding `MaxCapacity` evict the least-recently-used key prior to TTL expiration.
  - **Migration**: Configure `MessageDeduplicationOptions.MaxCapacity` to a positive integer sized for peak cardinality within the deduplication window, or use `EricksonLopez.Messaging.Idempotency` for distributed persistent deduplication.
    ```csharp
    using System;
    using EricksonLopez.Messaging.Middleware;

    // Before: Unbounded dictionary without capacity enforcement
    var store = new InMemoryMessageDeduplicationStore();

    // After: Bounded LRU capacity (100,000 default) with explicit > 0 validation
    var store = new InMemoryMessageDeduplicationStore(
        maxCapacity: 50_000,
        timeProvider: TimeProvider.System);
    ```

- **BC-012: Deterministic `IMessageTransport` Replacement Across Transport DI Extensions**
  - **Component**: `RabbitMqMessagingServiceCollectionExtensions`, `AzureServiceBusMessagingServiceCollectionExtensions`, `AwsSqsMessagingServiceCollectionExtensions`, `KafkaMessagingServiceCollectionExtensions` (`src/EricksonLopez.Messaging.RabbitMQ/RabbitMqMessagingServiceCollectionExtensions.cs:36-44`)
  - **Previous State**: Transport registration extensions appended or skipped `IMessageTransport` service descriptors depending on prior registrations (`AddMessaging()` registers `InMemoryMessageTransport` by default).
  - **Current State**: Transport `Add*MessagingTransport` extensions invoke `services.RemoveAll<IMessageTransport>()` (as well as `IBatchMessageTransport`, `IDeferableMessageTransport`, and `ITransportReadinessCheck`) prior to registering the provider singleton so the latest transport registration deterministically wins.
  - **Impact**: Configuration/DI Breaking. Registering multiple transports in the same `IServiceCollection` no longer retains earlier `IMessageTransport` registrations in `IEnumerable<IMessageTransport>`.
  - **Migration**: Register a single active `IMessageTransport` per host container, or register secondary transports as keyed/factory services if multi-broker bridging is required.
    ```csharp
    using EricksonLopez.Messaging;
    using EricksonLopez.Messaging.RabbitMQ;
    using Microsoft.Extensions.DependencyInjection;

    // Before: Multiple transport registrations remained stacked in IServiceCollection
    services.AddMessaging();
    services.AddRabbitMqMessagingTransport(o => o.HostName = "localhost");

    // After: Latest transport registration deterministically replaces prior transport descriptors
    services.AddMessaging();
    services.AddRabbitMqMessagingTransport(o => o.HostName = "localhost"); // Removes InMemory and registers RabbitMQ
    ```

- **BC-013: `InMemoryMessageProcessor` Delivery Count Header Mutation and 100 ms Delay on `NackRequeue`**
  - **Component**: `InMemoryMessageProcessor.ProcessMessageAsync` (`src/EricksonLopez.Messaging/Transport/InMemory/InMemoryMessageProcessor.cs:40-78`)
  - **Previous State**: Requeuing a message via `TransportAckResult.NackRequeue` re-published the original `TransportMessageMetadata` headers unchanged without incrementing delivery attempt counters or delaying redelivery.
  - **Current State**: Clones `Metadata.Headers` (case-insensitive) and increments both `"delivery-count"` and `"x-delivery-count"` headers after a 100 ms livelock-prevention delay before writing back to the channel (and drops messages exceeding `InMemoryTransportOptions.MaxDeliveryAttempts` when `> 0`).
  - **Impact**: Behavioral/Metadata Breaking. Requeued messages in `InMemoryMessageTransport` now carry mutated `"delivery-count"` and `"x-delivery-count"` headers and incur a 100 ms requeue delay.
  - **Migration**: Update tests asserting exact header count/immutability across `NackRequeue` redeliveries to account for `"delivery-count"` and `"x-delivery-count"`.
    ```csharp
    using System.Globalization;
    using EricksonLopez.Messaging.Contracts;

    // Before: Requeued messages retained identical headers without attempt counters
    bool hasCount = metadata.Headers?.ContainsKey("delivery-count") ?? false; // false

    // After: NackRequeue increments delivery-count and x-delivery-count after 100 ms delay
    int deliveryCount = int.Parse(metadata.Headers!["delivery-count"], CultureInfo.InvariantCulture);
    ```

- **BC-014: `DefaultMessageDispatcher` Constructor Binary Signature Extension (`CP0002`)**
  - **Component**: `DefaultMessageDispatcher` (`src/EricksonLopez.Messaging/Dispatch/DefaultMessageDispatcher.cs:64-75`)
  - **Previous State**: Primary constructor accepted 5 parameters (`serializer`, `middlewares`, `bindings`, `registrations`, `upcasters`).
  - **Current State**: Appended trailing optional 6th parameter `ObjectPool<MessageContext>? contextPool = null` for `MessageContext` object pooling, removing the 5-parameter constructor symbol from assembly IL.
  - **Impact**: Binary Breaking (`MissingMethodException`) for precompiled assemblies compiled against `2.0.0` calling the 5-parameter constructor directly; source-compatible for recompiled callers.
  - **Migration**: Recompile calling assemblies against `3.0.0`, or resolve `IMessageDispatcher` through dependency injection (`services.AddMessaging()`).
    ```csharp
    using System;
    using EricksonLopez.Messaging.Contracts;
    using EricksonLopez.Messaging.Dispatch;
    using EricksonLopez.Messaging.Serialization;
    using Microsoft.Extensions.ObjectPool;

    // Before: 2.0.0 binaries bound to the 5-parameter .ctor
    var dispatcher = new DefaultMessageDispatcher(
        new NativeAotJsonSerializer(),
        middlewares: null,
        bindings: null,
        registrations: null,
        upcasters: null);

    // After: Recompile against 3.0.0 (optional 6th parameter contextPool = null)
    var dispatcher = new DefaultMessageDispatcher(
        new NativeAotJsonSerializer(),
        middlewares: null,
        bindings: null,
        registrations: null,
        upcasters: null,
        contextPool: null);
    ```

- **BC-015: `MessagingEventPublisher` Constructor Binary Signature Extension (`CP0002`)**
  - **Component**: `MessagingEventPublisher` (`src/EricksonLopez.Messaging.Events/MessagingEventPublisher.cs:46-55`)
  - **Previous State**: Constructor accepted 2 parameters (`messagePublisher`, `options`).
  - **Current State**: Appended trailing optional 3rd parameter `ILogger<MessagingEventPublisher>? logger = null`, removing the 2-parameter constructor symbol from assembly IL.
  - **Impact**: Binary Breaking (`MissingMethodException`) for precompiled assemblies compiled against `2.0.0` calling the 2-parameter constructor directly; source-compatible for recompiled callers.
  - **Migration**: Recompile calling assemblies against `3.0.0`, or resolve `IEventPublisher` via `services.AddMessagingEventPublisher(...)`.
    ```csharp
    using EricksonLopez.Messaging.Contracts;
    using EricksonLopez.Messaging.Events;
    using Microsoft.Extensions.Logging.Abstractions;

    // Before: 2.0.0 binaries bound to the 2-parameter .ctor
    var publisher = new MessagingEventPublisher(messagePublisher, new MessagingEventsOptions());

    // After: Recompile against 3.0.0 (optional 3rd parameter logger = null)
    var publisher = new MessagingEventPublisher(
        messagePublisher,
        new MessagingEventsOptions(),
        NullLogger<MessagingEventPublisher>.Instance);
    ```

- **BC-016: Upstream Ecosystem `MAJOR` Contract Upgrades (`EricksonLopez.Result` `4.0.0`, `EricksonLopez.Events.Contracts` `3.0.0`)**
  - **Component**: `Directory.Packages.props` (`Directory.Packages.props:18-21`), `EricksonLopez.Messaging.Abstractions` (`src/EricksonLopez.Messaging.Abstractions/EricksonLopez.Messaging.Abstractions.csproj`), `EricksonLopez.Messaging.Events` (`src/EricksonLopez.Messaging.Events/EricksonLopez.Messaging.Events.csproj`)
  - **Previous State**: Referenced `EricksonLopez.Result` `3.0.0` and `EricksonLopez.Events.Contracts` `2.0.0`, exposing their types on `IMessageHandler<T>`, `IMessagePublisher`, `IDeadLetterQueue`, `IMessageTransport`, `IMessageMiddleware`, and `MessagingEventPublisher`.
  - **Current State**: Upgraded public contract dependencies to `EricksonLopez.Result` `4.0.0` and `EricksonLopez.Events.Contracts` `3.0.0` (plus `EricksonLopez.Events.CloudEvents` `3.0.0` and `EricksonLopez.Idempotency.Abstractions` `3.0.0`).
  - **Impact**: Binary/Compile-Time Breaking. Downstream projects referencing `EricksonLopez.Result` `3.x` or `EricksonLopez.Events.Contracts` `2.x` encounter package downgrade errors (`NU1605`) or type identity mismatches until upgraded and recompiled.
  - **Migration**: Upgrade downstream package references to `EricksonLopez.Result` `>= 4.0.0` and `EricksonLopez.Events.Contracts` `>= 3.0.0` and adapt to `Result` `4.0.0` / `Events` `3.0.0` breaking changes.
    ```xml
    <!-- Before -->
    <PackageReference Include="EricksonLopez.Result" Version="3.0.0" />
    <PackageReference Include="EricksonLopez.Events.Contracts" Version="2.0.0" />

    <!-- After -->
    <PackageReference Include="EricksonLopez.Result" Version="4.0.0" />
    <PackageReference Include="EricksonLopez.Events.Contracts" Version="3.0.0" />
    ```

- **BC-017: `GeneratedMessagingServiceCollectionExtensions` Visibility Narrowed from `public` to `internal`**
  - **Component**: `MessagingIncrementalGenerator.EmitGeneratedRegistrations` (`src/EricksonLopez.Messaging.Generators/MessagingIncrementalGenerator.cs:851`)
  - **Previous State**: The source generator emitted `public static class GeneratedMessagingServiceCollectionExtensions` containing `AddGeneratedMessagingHandlers(this IServiceCollection services)`.
  - **Current State**: Emits `internal static class GeneratedMessagingServiceCollectionExtensions` so each assembly's generated extension method remains encapsulated and avoids `CS0121` ambiguous call collisions when multiple projects reference `EricksonLopez.Messaging.Generators`.
  - **Impact**: Compile-Time Breaking (`CS0122` / `CS1061`) for solutions where an entrypoint assembly called `AddGeneratedMessagingHandlers()` generated inside a separate referenced project.
  - **Migration**: Reference `EricksonLopez.Messaging.Generators` in the composition-root assembly (the generator discovers handlers and contracts across referenced assemblies automatically), or expose an explicit `public` registration wrapper in the library project.
    ```csharp
    using Microsoft.Extensions.DependencyInjection;

    // Before: Composition root called GeneratedMessagingServiceCollectionExtensions from another assembly
    // (In Application.csproj) -> emitted public static class GeneratedMessagingServiceCollectionExtensions
    // (In Api.csproj) -> services.AddGeneratedMessagingHandlers();

    // After: Reference EricksonLopez.Messaging.Generators in the composition root or expose an explicit public helper
    public static class ApplicationModuleExtensions
    {
        public static IServiceCollection AddApplicationMessagingHandlers(this IServiceCollection services)
            => services.AddGeneratedMessagingHandlers();
    }
    ```

- **BC-018: `MessageConsumerOptions.CustomDeadLetterAckResult` Changes Post-DLQ Settlement to `Ack` and Returns `NackRequeue` on DLQ Failure**
  - **Component**: `MessageConsumerOptions.CustomDeadLetterAckResult` (`src/EricksonLopez.Messaging/Dispatch/MessageConsumerOptions.cs:53`), `MessageConsumer` (`src/EricksonLopez.Messaging/Dispatch/MessageConsumer.cs:295-330`)
  - **Previous State**: When an `IDeadLetterQueue` was registered, `MessageConsumer` always returned `TransportAckResult.DeadLetter` (even when `ForwardRawToDeadLetterAsync` threw an exception, causing silent message loss or double dead-lettering on brokers with native DLQs).
  - **Current State**: Returns `MessageConsumerOptions.CustomDeadLetterAckResult` (defaulting to `TransportAckResult.Ack`) when `IDeadLetterQueue.ForwardRawToDeadLetterAsync` succeeds, and returns `TransportAckResult.NackRequeue` when `ForwardRawToDeadLetterAsync` returns a failure `Result` or throws an exception.
  - **Impact**: Behavioral/Wire Breaking. Broker transports such as RabbitMQ (`BasicNack(requeue: false)`), Azure Service Bus, and Kafka no longer receive `TransportAckResult.DeadLetter` after a custom `IDeadLetterQueue` succeeds unless `CustomDeadLetterAckResult` is explicitly overridden.
  - **Migration**: Keep the `Ack` default when your custom `IDeadLetterQueue` is the system of record, or set `CustomDeadLetterAckResult = TransportAckResult.DeadLetter` if you intentionally require both custom and native broker dead-lettering.
    ```csharp
    using EricksonLopez.Messaging;
    using EricksonLopez.Messaging.Transport;
    using Microsoft.Extensions.DependencyInjection;

    // Before: Custom IDeadLetterQueue always returned TransportAckResult.DeadLetter
    services.AddMessaging(o => o.ConfigureConsumer(_ => { }));

    // After: Defaults to TransportAckResult.Ack after custom DLQ archive; override explicitly if needed
    services.AddMessaging(o => o.ConfigureConsumer(c =>
    {
        c.CustomDeadLetterAckResult = TransportAckResult.DeadLetter;
    }));
    ```

- **BC-019: `TransportMessageMetadata.Create` Positive `SchemaVersion` Guard, Reserved Header Stripping, and `CorrelationId` Default**
  - **Component**: `TransportMessageMetadata.Create` (`src/EricksonLopez.Messaging.Abstractions/Contracts/TransportMessageMetadata.cs:112-151`), `ReservedMessageHeaders` (`src/EricksonLopez.Messaging.Abstractions/Contracts/ReservedMessageHeaders.cs:11-63`)
  - **Previous State**: Accepted `schemaVersion <= 0`, stored user-supplied `headers` directly (allowing custom headers to overwrite reserved envelope keys such as `message-id`, `tenant-id`, `traceparent`, or `schema-version`), and defaulted `CorrelationId` to a separate random GUID distinct from `MessageId`.
  - **Current State**: Throws `ArgumentOutOfRangeException` when `schemaVersion <= 0`, strips all reserved framework header names (`ReservedMessageHeaders.SanitizeAndSnapshot`) into an immutable read-only dictionary, and defaults `CorrelationId` to `MessageId` when omitted.
  - **Impact**: Behavioral/Runtime Breaking. Callers passing `schemaVersion <= 0` receive `ArgumentOutOfRangeException`, reserved header keys passed via `MessagePublishOptions.Headers` or `MessageSendOptions.Headers` are dropped, and `CorrelationId` equals `MessageId` by default.
  - **Migration**: Ensure `SchemaVersion >= 1` and configure canonical envelope fields via `MessagePublishOptions` / `MessageSendOptions` properties (`MessageId`, `CorrelationId`, `TenantId`, `PartitionKey`, `SchemaVersion`) instead of raw `Headers`.
    ```csharp
    using System.Collections.Generic;
    using EricksonLopez.Messaging.Contracts;

    // Before: schemaVersion <= 0 was accepted and reserved headers could be passed in Headers
    var legacy = TransportMessageMetadata.Create(
        messageType: "orders.created.v1",
        schemaVersion: 0,
        headers: new Dictionary<string, string> { ["tenant-id"] = "t1", ["x-region"] = "us" });

    // After: SchemaVersion must be >= 1 and reserved envelope fields use explicit properties
    var metadata = TransportMessageMetadata.Create(
        messageType: "orders.created.v1",
        tenantId: "t1",
        schemaVersion: 1,
        headers: new Dictionary<string, string> { ["x-region"] = "us" });
    ```

- **BC-020: `MessageContext` Scope-Return Disposal Guard (`ObjectDisposedException`)**
  - **Component**: `MessageContext` (`src/EricksonLopez.Messaging.Abstractions/Contracts/MessageContext.cs:14-164`)
  - **Previous State**: `MessageContext` was a `sealed class` whose properties (`Metadata`, `ServiceProvider`, `CancellationToken`, `Message`, `Items`) remained readable indefinitely even after handler execution finished.
  - **Current State**: When `EnableMessageContextPooling()` is active and a `MessageContext` instance is returned to the `ObjectPool<MessageContext>` after handler completion, `ThrowIfDisposedOrReturned()` throws `ObjectDisposedException` on any subsequent property access (`MessageContext` was also unsealed to support `MessageContext<T>`).
  - **Impact**: Runtime Breaking (`ObjectDisposedException`) for handlers that capture the `MessageContext` reference into background fire-and-forget tasks outliving `HandleAsync`.
  - **Migration**: Copy needed scalar values (`context.Metadata.MessageId`, `context.Metadata.TenantId`, `context.Items[...]`) before `HandleAsync` returns rather than retaining the `MessageContext` reference across background tasks.
    ```csharp
    using System.Threading;
    using System.Threading.Tasks;
    using EricksonLopez.Messaging.Contracts;
    using EricksonLopez.Result;

    // Before: Capturing MessageContext in background work succeeded even after scope exit
    // _ = Task.Run(() => LogAsync(context.Metadata.MessageId));

    // After: Extract required metadata values synchronously before HandleAsync returns
    public ValueTask<Result> HandleAsync(
        OrderCreated message,
        MessageContext context,
        CancellationToken cancellationToken)
    {
        string messageId = context.Metadata.MessageId;
        string? tenantId = context.Metadata.TenantId;
        _ = Task.Run(() => AuditAsync(messageId, tenantId));
        return ValueTask.FromResult(Result.Success());
    }
    ```

- **BC-021: `EricksonLopez.Messaging.Analyzers` Expanded Compile-Time Error Enforcement (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010`)**
  - **Component**: `MessageTypeAttributeAnalyzer` (`src/EricksonLopez.Messaging.Analyzers/Analyzers/MessageTypeAttributeAnalyzer.cs:45-163`), `DomainBoundaryAnalyzer`, `HandlerAsyncAnalyzer`, `InvalidHandlerLifetimeAnalyzer`, `HandlerMustReturnResultAnalyzer`
  - **Previous State**: `ELMSG002` only checked presence of `[MessageType]`; `ELMSG005` only checked direct property types; `ELMSG008` only checked `.Result`/`.Wait()`/`.GetResult()` on `class` handlers; `ELMSG004` only checked `AddSingleton`/`AddTransient`/`TryAdd*`; `ELMSG010` ignored explicit interface implementations.
  - **Current State**: All five `DiagnosticSeverity.Error` rules enforce stricter static checks: `ELMSG002` rejects empty/whitespace/control-char/duplicate `[MessageType]` identifiers; `ELMSG005` inspects nested generic collections, arrays, and root `Domain` namespaces; `ELMSG008` inspects `struct` handlers, `Task.WaitAll`/`WaitAny`, `Thread.Sleep`, and `ConfiguredTaskAwaitable.GetResult()`; `ELMSG004` flags keyed singleton/transient and `ServiceDescriptor` factories; `ELMSG010` inspects explicit `IMessageHandler<T>.HandleAsync` implementations.
  - **Impact**: Compile-Time Breaking (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010` compiler errors) on previously accepted contracts or handlers violating these invariants.
  - **Migration**: Assign unique non-whitespace `[MessageType("...")]` strings, replace domain entity collections on messages with primitive DTOs, use `await` instead of blocking calls, and register handlers strictly as scoped.
    ```csharp
    using System;
    using System.Collections.Generic;
    using EricksonLopez.Messaging.Attributes;
    using EricksonLopez.Messaging.Contracts;

    // Before: Nested domain entities in List<T> and duplicate [MessageType] compiled
    [MessageType("orders.created.v1")]
    public sealed record OrderCreatedV1(List<OrderEntity> Items) : IMessage;

    // After: Unique [MessageType] and primitive/DTO properties only
    [MessageType("orders.created.v2")]
    public sealed record OrderCreatedV2(IReadOnlyList<OrderLineDto> Items) : IMessage;
    public sealed record OrderLineDto(Guid ProductId, int Quantity);
    ```

- **BC-022: `MessageDeduplicationMiddleware` & `InMemoryMessageDeduplicationStore` Tenant/Handler-Scoped Lifecycle Claims**
  - **Component**: `MessageDeduplicationMiddleware.InvokeWithLifecycleStoreAsync` (`src/EricksonLopez.Messaging/Middleware/MessageDeduplicationMiddleware.cs:66-148`), `InMemoryMessageDeduplicationStore` (`src/EricksonLopez.Messaging/Middleware/InMemoryMessageDeduplicationStore.cs:205-295`)
  - **Previous State**: `InMemoryMessageDeduplicationStore` keyed entries globally by `messageId` alone (`IMessageDeduplicationStore`), suppressing identical `messageId` values across distinct tenants or multiple `Pub/Sub` handlers.
  - **Current State**: `InMemoryMessageDeduplicationStore` implements `IMessageIdempotencyLifecycleStore`, keying deduplication claims by `(MessageId, TenantId, HandlerScope)` and tracking active `InFlight` vs `Completed` leases (`RejectInFlightDuplicates = true` returns `Error.Conflict("Messaging.Deduplication.InFlightConflict", ...)` so the consumer issues `NackRequeue`).
  - **Impact**: Behavioral Breaking. Multi-tenant messages or multi-handler Pub/Sub subscriptions sharing a `MessageId` now deduplicate independently per `(TenantId, HandlerScope)` instead of globally colliding.
  - **Migration**: Ensure `TransportMessageMetadata.TenantId` is populated consistently per tenant, and enable `options.RejectInFlightDuplicates = true` when broker redelivery on concurrent in-flight duplicates is desired.
    ```csharp
    using EricksonLopez.Messaging;
    using Microsoft.Extensions.DependencyInjection;

    // Before: Single global deduplication key by MessageId across all handlers and tenants
    services.AddMessaging(o => o.AddDeduplication());

    // After: Scoped by (TenantId, HandlerScope, MessageId) with optional in-flight conflict rejection
    services.AddMessaging(o => o.AddDeduplication(d =>
    {
        d.RejectInFlightDuplicates = true;
    }));
    ```

- **BC-023: `KafkaMessageTransport` Commits Offsets on `DeadLetter` and Seeks Back on `NackRequeue`**
  - **Component**: `KafkaMessageTransport` (`src/EricksonLopez.Messaging.Kafka/KafkaMessageTransport.cs:360-445`)
  - **Previous State**: When `EnableAutoCommit = false`, only `TransportAckResult.Ack` committed the Kafka consumer offset; `TransportAckResult.DeadLetter` left the offset uncommitted and `TransportAckResult.NackRequeue` advanced past the message without seeking back.
  - **Current State**: Both `TransportAckResult.Ack` and `TransportAckResult.DeadLetter` advance and commit the partition offset, while `TransportAckResult.NackRequeue` seeks the consumer partition back to the failed offset for redelivery.
  - **Impact**: Behavioral/Broker Settlement Breaking. Dead-lettered Kafka messages no longer block partition offset progression, and requeued messages immediately re-seek in manual-commit mode.
  - **Migration**: Ensure `MessageConsumerOptions` routes non-retryable failures to an `IDeadLetterQueue` (or sets `CustomDeadLetterAckResult`) and bound retries in `RetryOptions` when `NackRequeue` is active.
    ```csharp
    using EricksonLopez.Messaging.Kafka;
    using Microsoft.Extensions.DependencyInjection;

    // Before: DeadLetter left Kafka offset uncommitted; NackRequeue did not seek partition offset
    services.AddKafkaMessagingTransport(o => o.EnableAutoCommit = false);

    // After: Ack and DeadLetter commit offsets; NackRequeue seeks partition offset for redelivery
    services.AddKafkaMessagingTransport(o =>
    {
        o.EnableAutoCommit = false;
        o.MaxPendingOffsetsPerPartition = 1000;
    });
    ```

- **BC-024: `AwsSqsMessageTransport` Overflow Header Packing (`_elm_headers`), FIFO Default Group Assignment, and `NackRequeue` Visibility Reset**
  - **Component**: `AwsSqsMessageTransport` (`src/EricksonLopez.Messaging.AwsSqs/AwsSqsMessageTransport.cs:34-480`)
  - **Previous State**: Sent all custom headers as individual SQS `MessageAttributeValue` entries (failing when exceeding SQS's 10-attribute limit), forwarded `metadata.PartitionKey` directly as `MessageGroupId` on FIFO queues (even when `null`), and did not reset `VisibilityTimeout` on `NackRequeue`.
  - **Current State**: Packs overflow custom headers beyond 10 attributes into a JSON `_elm_headers` attribute, assigns `"default"` as `MessageGroupId` on `.fifo` queues when `PartitionKey` is null/whitespace, and calls `ChangeMessageVisibilityAsync(..., visibilityTimeout: 0)` on `TransportAckResult.NackRequeue`.
  - **Impact**: Wire/Broker Protocol Breaking. External consumers reading raw SQS messages with >9 headers must read custom overflow keys from `_elm_headers`, and requeued messages become immediately visible instead of waiting for the queue's default `VisibilityTimeout`.
  - **Migration**: Update external non-`EricksonLopez.Messaging` SQS consumers to unpack `_elm_headers` when more than 10 attributes are used, and supply explicit `PartitionKey` values for FIFO ordering streams.
    ```csharp
    using EricksonLopez.Messaging.Contracts;

    // Before: >10 total SQS attributes failed; null PartitionKey on .fifo sent null MessageGroupId
    var options = new MessagePublishOptions { PartitionKey = null };

    // After: Supply explicit PartitionKey for .fifo streams; overflow custom headers pack into _elm_headers
    var options = new MessagePublishOptions { PartitionKey = "tenant-42-orders" };
    ```

### Added
- **Distributed Idempotency Integration Package (`EricksonLopez.Messaging.Idempotency`)**:
  - Debuting package bridging `IMessageDeduplicationStore` and `IMessageIdempotencyLifecycleStore` with `EricksonLopez.Idempotency.Abstractions` (`3.0.0`), registered via `services.AddMessagingIdempotency(...)` with `MarkCompletedAsync` durable completion fencing.
- **CloudEvents v1.0 Integration & Event Context Bridge (`EricksonLopez.Messaging.Events`, `ADR-057`)**:
  - Integrated `EricksonLopez.Events.CloudEvents` (`3.0.0`) with `UseCloudEventsEnvelope`, `PropagateCloudEventsHeaders`, `DefaultSource`, `SchemaBaseUri`, and `OnPublishFailed` on `MessagingEventsOptions`.
  - Added `PublishEnvelopeAsync`, `PublishCloudEventAsync`, `CloudEventMessageHandlerAdapter<TEvent>`, `AddMessagingCloudEventHandler<TEvent, THandler>`, and `AddMessagingCloudEventEnvelopeHandler<TEvent, THandler>`.
- **Transport Readiness, Health Checks, and `MessageContext` Pooling**:
  - Added `ITransportReadinessCheck` implemented across all five transports (`InMemory`, `RabbitMQ`, `AzureServiceBus`, `AwsSqs`, `Kafka`) plus `AddMessagingLivenessCheck` and `AddMessagingReadinessCheck`.
  - Added `MessagingOptionsBuilder.EnableMessageContextPooling(int maximumRetained = ...)` and `MessageContext<T>`.
  - Added `IKnownMessageTypeRegistry`, `AwsSqsMessageTransport` `IBatchMessageTransport` support, `UseRawJsonPayload` on `AwsSqsTransportOptions`, `UseSessions`/`SubscriptionName`/`MaxAutoLockRenewalDuration` on `AzureServiceBusTransportOptions`, TLS/SASL and offset controls on `KafkaTransportOptions`, and URI/TLS/confirm controls on `RabbitMqTransportOptions`.
- **Native AOT `JsonMetadataServices` Source Generation**:
  - Upgraded `MessagingIncrementalGenerator` to emit reflection-free `JsonTypeInfo` metadata graphs (`JsonMetadataGraphBuilder`) and discover contracts across referenced assemblies.

### Changed
- **Pure `.NET 10.0 LTS` Synchronization & Diagnostics**:
  - Migrated internal locking to `System.Threading.Lock` (`Lock.EnterScope()`) across dispatcher, consumer, middleware, and transports.
  - Updated `MessagingDiagnostics.Version` to `"3.0.0"` and added `MessagesPublishFailed`, `MessagesDeadLettered`, `InFlightMessages`, `TagMessageType`, and `UnknownMessageTypeTag`.
  - Configured `NativeAotJsonSerializer` to strip UTF-8 BOMs prior to deserialization and combine all DI-registered `IJsonTypeInfoResolver` instances.

### Security
- **Secret Redaction & Header Sanitization**:
  - Added `SecretRedactor` to redact sensitive credential tokens and connection strings from `ExceptionHandlingMiddleware`, `TracingMiddleware`, and `MessagePublisher` error descriptions and OpenTelemetry status strings.
  - Added `ReservedMessageHeaders` enforcement across `TransportMessageMetadata.Create` and all broker transports to prevent spoofing of canonical envelope headers (`message-id`, `tenant-id`, `traceparent`, `schema-version`).

## [2.0.0] - 2026-09-23

### Breaking Changes
- **BC-001: IMessageUpcasterInvoker.TargetType Property Added**
  - **Component**: `src/EricksonLopez.Messaging/Middleware/IMessageUpcasterInvoker.cs:21`
  - **Previous State**: Interface only exposed `Type SourceType { get; }` and `object Upcast(...)`.
  - **Current State**: Requires implementers to declare `Type TargetType { get; }` indicating the destination contract type.
  - **Impact**: Custom classes implementing `IMessageUpcasterInvoker` directly fail to compile with `CS0535` until `TargetType` is implemented.
  - **Migration**: Add `public Type TargetType => typeof(TNewMessage);` to any custom `IMessageUpcasterInvoker` implementation or inherit from `MessageUpcasterInvoker<TOld, TNew, TUpcaster>`.
    ```csharp
    // Before: Custom upcaster invoker implemented SourceType and Upcast only
    public class CustomUpcasterInvoker : IMessageUpcasterInvoker
    {
        public Type SourceType => typeof(OrderPlacedV1);
        public object Upcast(object oldMessage) => oldMessage;
    }

    // After: Implements TargetType indicating destination message contract type
    public class CustomUpcasterInvoker : IMessageUpcasterInvoker
    {
        public Type SourceType => typeof(OrderPlacedV1);
        public Type TargetType => typeof(OrderPlacedV2);
        public object Upcast(object oldMessage) => oldMessage;
    }
    ```

- **BC-002: DefaultMessageDispatcher Constructor Signature and Binding Collection Type**
  - **Component**: `src/EricksonLopez.Messaging/Dispatch/DefaultMessageDispatcher.cs:64`
  - **Previous State**: Constructor accepted `IDictionary<string, HandlerBinding>?` mapping each message type name to a single `HandlerBinding`.
  - **Current State**: Constructor requires `IDictionary<string, IReadOnlyList<HandlerBinding>>?` to support multi-handler Pub/Sub dispatch, appends `IEnumerable<IMessageUpcasterInvoker>? upcasters = null`, and removes the 4-parameter constructor symbol from assembly metadata.
  - **Impact**: Manual callers instantiating `DefaultMessageDispatcher` fail compilation or throw `MissingMethodException` if precompiled.
  - **Migration**: Recompile callers against `2.0.0` and wrap single bindings in a list, or resolve `IMessageDispatcher` via `services.AddMessaging()`.
    ```csharp
    // Before: Instantiated with 1:1 binding dictionary
    var dispatcher = new DefaultMessageDispatcher(new Dictionary<string, HandlerBinding>());

    // After: Requires multi-binding list dictionary and optional upcasters
    var dispatcher = new DefaultMessageDispatcher(
        new Dictionary<string, IReadOnlyList<HandlerBinding>>(),
        upcasters: null);
    ```

- **BC-003: RetryMiddleware Constructor Signature Binary Change**
  - **Component**: `src/EricksonLopez.Messaging/Middleware/RetryMiddleware.cs:41`
  - **Previous State**: Precompiled assemblies referenced the 3-parameter constructor `.ctor(int, TimeSpan?, TimeProvider?)`.
  - **Current State**: Replaced in assembly IL by a 5-parameter constructor accepting optional `maxDelay` and `shouldRetry` parameters.
  - **Impact**: Precompiled third-party assemblies calling `new RetryMiddleware(maxRetries, initialDelay, timeProvider)` without recompiling throw `MissingMethodException`.
  - **Migration**: Recompile calling assemblies against `2.0.0`, or use the options-based constructor overload `new RetryMiddleware(new RetryOptions { ... })`.
    ```csharp
    // Before: Instantiated with 3 arguments
    var middleware = new RetryMiddleware(3, TimeSpan.FromSeconds(1), timeProvider);

    // After: Recompile or use options-based overload
    var middleware = new RetryMiddleware(new RetryOptions
    {
        MaxRetries = 3,
        InitialDelay = TimeSpan.FromSeconds(1),
        TimeProvider = timeProvider
    });
    ```

- **BC-004: MessagePublisher Constructor Signature Binary Change**
  - **Component**: `src/EricksonLopez.Messaging/Dispatch/MessagePublisher.cs:38`
  - **Previous State**: Precompiled assemblies referenced the 2-parameter constructor `.ctor(IMessageTransport, IMessageSerializer)`.
  - **Current State**: Replaced in assembly IL by a 3-parameter constructor accepting `IEnumerable<IPartitionKeyResolver>? partitionKeyResolvers = null`.
  - **Impact**: Precompiled binaries calling `new MessagePublisher(transport, serializer)` without recompiling throw `MissingMethodException`.
  - **Migration**: Recompile client code against `2.0.0` or resolve `IMessagePublisher` from dependency injection via `services.AddMessaging()`.
    ```csharp
    // Before: Accepted 2 arguments
    var publisher = new MessagePublisher(transport, serializer);

    // After: Recompile or pass optional partition key resolvers
    var publisher = new MessagePublisher(transport, serializer, partitionKeyResolvers: null);
    ```

- **BC-005: MessageConsumer Constructor Signature Binary Change**
  - **Component**: `src/EricksonLopez.Messaging/Dispatch/MessageConsumer.cs:57`
  - **Previous State**: Precompiled assemblies referenced the 6-parameter constructor `.ctor(IMessageTransport, IMessageDispatcher, IServiceScopeFactory, IEnumerable<string>?, IEnumerable<IHandlerRegistration>?, ILogger<MessageConsumer>?)`.
  - **Current State**: Replaced in assembly IL by a 7-parameter constructor accepting `IOptions<MessageConsumerOptions>? options = null`.
  - **Impact**: Precompiled binaries calling the 6-parameter constructor without recompiling throw `MissingMethodException`.
  - **Migration**: Recompile client code against `2.0.0` or resolve `IMessageConsumer` via `services.AddMessaging()`.
    ```csharp
    // Before: Accepted 6 arguments
    var consumer = new MessageConsumer(transport, dispatcher, scopeFactory, topics, registrations, logger);

    // After: Recompile or pass optional consumer options
    var consumer = new MessageConsumer(transport, dispatcher, scopeFactory, topics, registrations, logger, options: null);
    ```

- **BC-006: NativeAotJsonSerializer Removal of Reflection Fallback**
  - **Component**: `src/EricksonLopez.Messaging/Serialization/NativeAotJsonSerializer.cs:73`
  - **Previous State**: `CreateDefaultOptions()` registered `DefaultJsonTypeInfoResolver`, allowing arbitrary message classes without source-generated metadata to serialize via runtime reflection.
  - **Current State**: Removed `DefaultJsonTypeInfoResolver` from `CreateDefaultOptions()`; only contracts registered in a source-generated `JsonSerializerContext` or custom `IJsonTypeInfoResolver` are supported.
  - **Impact**: Unregistered message contracts throw `NotSupportedException` during serialization or deserialization.
  - **Migration**: Register message contract types in a `JsonSerializerContext` using `[JsonSerializable(typeof(TMessage))]` or install `EricksonLopez.Messaging.Generators` to emit contexts at compile time.
    ```csharp
    // Before: Arbitrary message types serialized via runtime reflection
    var serializer = new NativeAotJsonSerializer();

    // After: Message types must be registered in a source-generated JsonSerializerContext
    [JsonSerializable(typeof(OrderPlaced))]
    internal partial class MessagingJsonContext : JsonSerializerContext { }

    var options = new JsonSerializerOptions { TypeInfoResolver = MessagingJsonContext.Default };
    var serializer = new NativeAotJsonSerializer(options);
    ```

- **BC-007: EricksonLopez.Messaging.Kafka AOT Compatibility Disabled**
  - **Component**: `src/EricksonLopez.Messaging.Kafka/EricksonLopez.Messaging.Kafka.csproj:7`
  - **Previous State**: Inherited `<IsAotCompatible>true</IsAotCompatible>` globally from `Directory.Build.props`.
  - **Current State**: Explicitly sets `<IsAotCompatible>false</IsAotCompatible>` due to `Confluent.Kafka` / `librdkafka` dynamic interop constraints.
  - **Impact**: Applications compiling with `<PublishAot>true</PublishAot>` and `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` referencing `EricksonLopez.Messaging.Kafka` receive AOT compatibility diagnostics.
  - **Migration**: Exclude the Kafka transport from Native AOT single-file executables or use Azure Service Bus, RabbitMQ, or AWS SQS transports for AOT-targeted services.
    ```xml
    <!-- Before: Referenced Kafka package in Native AOT project -->
    <PackageReference Include="EricksonLopez.Messaging.Kafka" Version="1.0.0" />

    <!-- After: Use RabbitMQ, Azure Service Bus, or SQS for Native AOT single-file deployments -->
    <PackageReference Include="EricksonLopez.Messaging.RabbitMQ" Version="2.0.0" />
    ```

- **BC-008: MessageConsumer DLQ Routing and UnhandledFailureAckResult Default Change to NackRequeue**
  - **Component**: `src/EricksonLopez.Messaging/Dispatch/MessageConsumerOptions.cs:21`
  - **Previous State**: Functional handler failures (`Result.Failure(...)`) were acknowledged (`TransportAckResult.Ack`) and silently discarded regardless of `IDeadLetterQueue` registration, and messages cancelled during host shutdown could be acknowledged.
  - **Current State**: Failed dispatches forward to `IDeadLetterQueue` (`TransportAckResult.DeadLetter`) when registered, otherwise return `MessageConsumerOptions.UnhandledFailureAckResult` which now defaults to `TransportAckResult.NackRequeue` (preserving at-least-once delivery); shutdown cancellations also return `TransportAckResult.NackRequeue`.
  - **Impact**: Unhandled functional failures without an `IDeadLetterQueue` are requeued by default rather than silently dropped/acknowledged on the broker.
  - **Migration**: Register an `IDeadLetterQueue` implementation, set `UnhandledFailureAckResult = TransportAckResult.DeadLetter` when relying on native broker DLQs, or explicitly set `opts.ConfigureConsumer(c => c.UnhandledFailureAckResult = TransportAckResult.Ack)` if silent discard is intended.
    ```csharp
    // Before: Functional handler failures were silently acknowledged and dropped
    options.UnhandledFailureAckResult = TransportAckResult.Ack;

    // After: Unhandled handler failures requeue by default to ensure at-least-once delivery
    // To route to dead-letter queue, register IDeadLetterQueue or configure options
    options.UnhandledFailureAckResult = TransportAckResult.DeadLetter;
    ```

- **BC-009: AwsSqsMessageTransport Concurrent Batch Execution**
  - **Component**: `src/EricksonLopez.Messaging.AwsSqs/AwsSqsMessageTransport.cs:393`
  - **Previous State**: Messages returned within each SQS `ReceiveMessage` poll batch were processed sequentially on a single task loop.
  - **Current State**: SQS poll batches execute concurrently via `Parallel.ForEachAsync` bounded by `TransportSubscriptionOptions.MaxConcurrency`.
  - **Impact**: Non-thread-safe AWS SQS message handlers or workloads assuming sequential execution within a single poll batch will experience concurrent handler invocations.
  - **Migration**: Make message handlers stateless/thread-safe, or set `TransportSubscriptionOptions.MaxConcurrency = 1` when strict sequential batch processing is required.
    ```csharp
    // Before: Poll batches executed sequentially on a single task loop
    // Handlers did not require thread safety within a poll batch

    // After: Poll batches execute concurrently via Parallel.ForEachAsync
    // Configure MaxConcurrency = 1 if handlers require strict sequential execution
    var subscriptionOptions = new TransportSubscriptionOptions
    {
        MaxConcurrency = 1
    };
    ```

- **BC-010: InMemoryMessageTransport Deterministic Partition Routing**
  - **Component**: `src/EricksonLopez.Messaging/Transport/InMemory/InMemoryMessageTransport.cs:77`
  - **Previous State**: In-memory subscriptions dispatched all messages through a single shared channel guarded by a concurrency semaphore.
  - **Current State**: Routes messages through partitioned worker channels hashed by `PartitionKey`, serializing execution per partition key.
  - **Impact**: Workloads publishing distinct messages with an identical `PartitionKey` can no longer execute concurrently across multiple workers.
  - **Migration**: Omit `PartitionKey` when unordered parallel worker distribution is desired, or use distinct partition keys per independent ordering stream.
    ```csharp
    // Before: Messages with the same partition key processed on arbitrary parallel threads

    // After: Messages sharing the same PartitionKey are routed to a dedicated channel
    // guaranteeing strict FIFO ordering per partition
    var message = new TransportMessage(payload, new TransportMessageMetadata
    {
        PartitionKey = "customer-123"
    });
    ```

### Added
- **Message Deduplication & Idempotency Pipeline**:
  - `IMessageDeduplicationStore`: Storage contract for atomic idempotency lease acquisition and release (`TryAcquireAsync`, `ReleaseAsync`).
  - `InMemoryMessageDeduplicationStore`: Thread-safe in-memory deduplication provider with sliding expiration and `TimeProvider` support.
  - `MessageDeduplicationMiddleware` & `MessageDeduplicationOptions`: Pipeline middleware preventing duplicate message execution in at-least-once transport delivery.
  - Builder extension `opts.AddDeduplication(Action<MessageDeduplicationOptions>?)` on `MessagingOptionsBuilder`.
- **Partition Routing & Dynamic Key Resolution**:
  - `IPartitionKeyResolver`: Zero-reflection contract for resolving message partition keys dynamically at runtime without reflection.
  - `PartitionKeyInfo`: Compile-time model in `EricksonLopez.Messaging.Generators` for static partition key extraction.
- **Consumer Concurrency Tuning & Dispatch Enhancements**:
  - `MessageConsumerOptions`: Fine-grained configuration for `MaxConcurrency`, `PrefetchCount`, and `UnhandledFailureAckResult`.
  - `MessageDispatchItem`: Minimal-allocation struct encapsulating raw payload and transport metadata for batch dispatch.
  - `IHandlerRegistry`: Clean registry interface separating handler registration mechanics from the concrete dispatcher.

## [1.0.0] - 2026-08-28

### Added
- **Batch Publishing & Transport Optimization**:
  - `IBatchMessageTransport`: Opt-in interface for bulk publish operations with native transport-level batching.
  - `IMessagePublisher.PublishBatchAsync<T>` & `SendBatchAsync<T>`: High-throughput batch publishing APIs with transparent single-message fallback.
  - Implemented `IBatchMessageTransport` in `AzureServiceBusMessageTransport` using `ServiceBusMessageBatch` memory-safe chunking.
  - Documented decision in [ADR-021: Batch Publishing and Transport Optimization](docs/adr/adr-021-batch-publishing-and-transport-optimization.md).
- **Schema Versioning & Message Upcasting**:
  - `IMessageUpcaster`: Interface for versioned contract migrations (`Upcast`).
  - `MessageUpcastingMiddleware`: Pipeline middleware executing before handler dispatch to transform legacy schemas.
  - Added `AddMessageUpcaster<TUpcaster>()` and `AddUpcasting()` builder extensions.
  - Documented decision in [ADR-023: Schema Versioning and Message Upcasting](docs/adr/adr-023-schema-versioning-and-message-upcasting.md).
- **Native AOT & Source Generator Enhancements**:
  - `MessagingIncrementalGenerator` automatically emits `GeneratedMessagingJsonSerializerContext` pre-configured with all compile-time discovered `IMessage` types.
  - Seamless zero-reflection JSON serialization avoiding `IL2026` / `IL3050` trimming warnings.
  - Documented decision in [ADR-022: Source Generated JSON Serializer Context](docs/adr/adr-022-source-generated-json-serializer-context.md).
- **Cloud & Message Broker Transports**:
  - `EricksonLopez.Messaging.AwsSqs`: Production-ready AWS SQS message transport with long polling, FIFO grouping/deduplication, and DI extensions.
  - `EricksonLopez.Messaging.Kafka`: High-throughput Apache Kafka transport with header propagation, partition key routing, auto/manual commit modes, and DI extensions.
  - `EricksonLopez.Messaging.AzureServiceBus`: Enterprise Azure Service Bus transport with Connection String or Managed Identity (`TokenCredential` / `DefaultAzureCredential`) and scheduled delivery.
  - `EricksonLopez.Messaging.RabbitMQ`: AMQP-based messaging with connection recovery, persistent delivery, and dead-lettering.
  - `InMemoryMessageTransport`: High-throughput `System.Threading.Channels` in-memory transport with backpressure support (`ChannelCapacity`, `FullMode`). Implements `IMessageTransport`, `IDeferableMessageTransport` (using `Task.Delay` and `TimeProvider`), and `IBatchMessageTransport`.
- **Testing Utilities**:
  - `EricksonLopez.Messaging.Testing`: Standalone NuGet package featuring `InMemoryTestHarness`, `PublishedMessageList`, `ConsumedMessageList`, and asynchronous wait helpers (`WaitUntilPublishedAsync`, `WaitUntilConsumedAsync`).
- **Resiliency Middlewares**:
  - `CircuitBreakerMiddleware` & `CircuitBreakerOptions`: High-performance circuit breaker state machine (`Closed`, `Open`, `HalfOpen`) with `TimeProvider` support for fast-fail protection ([ADR-018](docs/adr/adr-018-circuit-breaker-middleware.md)).
  - `HandlerTimeoutMiddleware` & `HandlerTimeoutOptions`: Maximum execution duration limiter using linked cancellation tokens ([ADR-019](docs/adr/adr-019-handler-timeout-middleware.md)).
  - `RetryMiddleware`: Exponential backoff with jitter and injectable `TimeProvider`.
  - Added `AddCircuitBreaker` and `AddHandlerTimeout` builder extensions to `MessagingOptionsBuilder`.
- **Roslyn Diagnostic Analyzers**:
  - `ELMSG010` (`HandlerMustReturnResultAnalyzer`): Enforces that `IMessageHandler<T>.HandleAsync` returns `ValueTask<Result>`.
  - `ELMSG004` (`InvalidHandlerLifetimeAnalyzer`): Enforces that message handlers are registered only as `Scoped` services, flagging `AddSingleton` and `AddTransient` misuse.
  - `ELMSG002` (`MessageTypeAttributeAnalyzer`): Ensures all `IMessage` contracts declare `[MessageType("...")]`.
  - `ELMSG005` (`DomainBoundaryAnalyzer`): Prohibits exposing Domain entities directly on message contracts.
  - `ELMSG008` (`HandlerAsyncAnalyzer`): Prohibits synchronous blocking (`.Result`, `.Wait()`, `.GetAwaiter().GetResult()`) inside message handlers.
  - Documented in [ADR-020: ELMSG004 and ELMSG010 Diagnostic Analyzers](docs/adr/adr-020-elmsg004-elmsg010-analyzers.md).
- **Scheduled Delivery & Message Deferral**:
  - `IDeferableMessageTransport`: Non-breaking opt-in interface for delayed redelivery and broker scheduling ([ADR-016](docs/adr/adr-016-delayed-redelivery-and-message-deferral.md)).
- **Observability**:
  - `EricksonLopez.Messaging.OpenTelemetry`: W3C Trace Context propagation, activity enrichment, and messaging metrics (`MessagesPublished`, `MessagesReceived`, `MessagesFailed`, `ProcessingDuration`).
- **Architectural Documentation**:
  - Comprehensive `README.md` and `docs/architecture.md`.
  - Complete ecosystem integration guide in `docs/ecosystem-integration.md`.
  - Full set of Architectural Decision Records (`ADR-001` through `ADR-025`).
- **`MessagePublishOptions` and `MessageSendOptions` as Mutable Sealed Classes**:
  - Established that publish/send option objects are intentionally mutable `sealed class` types using object initializer syntax (not immutable records), documented in [ADR-024](docs/adr/adr-024-publish-options-mutable-class-vs-record.md).

### Changed
- Decoupled `EricksonLopez.Messaging.Abstractions` from local project references in favor of the published `EricksonLopez.Result` NuGet package.
- Consolidated solution structure in `EricksonLopez.Messaging.slnx`.

[Unreleased]: https://github.com/ericksonlopezf/dotnet-messaging/compare/v3.0.0...HEAD
[3.0.0]: https://github.com/ericksonlopezf/dotnet-messaging/compare/v2.0.0...v3.0.0
[2.0.0]: https://github.com/ericksonlopezf/dotnet-messaging/compare/v1.0.0...v2.0.0
[1.0.0]: https://github.com/ericksonlopezf/dotnet-messaging/releases/tag/v1.0.0
