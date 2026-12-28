# Progressive Showcase Reference Guide (Levels 00 to 11)

This document serves as the canonical curriculum and reference guide for the [EricksonLopez.Messaging.Showcase](../../samples/EricksonLopez.Messaging.Showcase/Program.cs) reference project. Each level illustrates a progressive architectural tier of the framework using exclusively verified public APIs.

---

## Progressive Learning Curriculum

```mermaid
flowchart TD
    L0["Level 00: Conceptual & Invariant Foundation"] --> L1["Level 01: Quick Start"]
    L1 --> L2["Level 02: Full Configuration & Options"]
    L2 --> L3["Level 03: Core Use Cases (Pub/Sub, Send, Batch)"]
    L3 --> L4["Level 04: Advanced Integration (Generators & CloudEvents)"]
    L4 --> L5["Level 05: Background Processing & Lifecycle"]
    L5 --> L6["Level 06: Error Handling & Resilience"]
    L6 --> L7["Level 07: Scalability & Batch Transport"]
    L7 --> L8["Level 08: Custom Middleware, Transports & Serializers"]
    L8 --> L9["Level 09: Broker Extensions & DI"]
    L9 --> L10["Level 10: Enterprise Patterns & Test Harness"]
    L10 --> L11["Level 11: Comprehensive Public API Coverage Gate"]
```

---

### Level 00 — Conceptual Architecture
- **Detailed Guide**: [level-00-introduction.md](level-00-introduction.md)
- **Purpose**: Understand the framework's architectural principles, design goals, and value proposition.
- **Core Tenets**:
  - Zero runtime reflection lookups (`Type.GetType`, `MethodInfo.Invoke`).
  - Functional railway control flow via `Result` / `ValueTask<Result>` (`EricksonLopez.Result`).
  - Unified transport abstraction across diverse broker topologies.
- **Reference Code**: [Level00_Conceptual.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level00_Conceptual.cs).

---

### Level 01 — Quick Start
- **Detailed Guide**: [level-01-event-bus-and-transports.md](level-01-event-bus-and-transports.md)
- **Purpose**: Launch a minimal working pub/sub bus in three lines of code with zero external infrastructure.
- **Key APIs Demonstrated**:
  - `builder.Services.AddMessaging()`
  - `builder.Services.AddMessageHandler<PingMessage, PingHandler>()`
  - `IMessagePublisher.PublishAsync(message)`
- **Reference Code**: [Level01_QuickStart.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level01_QuickStart.cs).

---

### Level 02 — Full Configuration
- **Detailed Guide**: [level-02-middleware-and-telemetry.md](level-02-middleware-and-telemetry.md)
- **Purpose**: Configure resiliency options, concurrency tuning, and health checks via the fluent builder.
- **Key APIs Demonstrated**:
  - `MessagingOptionsBuilder`: `AddCircuitBreaker`, `AddHandlerTimeout`, `AddRetry`, `AddUpcasting`, `AddDeduplication`, `ConfigureConsumer`.
  - `services.AddMessagingHealthCheck()`
  - `InMemoryTransportOptions` and `TransportSubscriptionOptions`.
- **Reference Code**: [Level02_Configuration.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level02_Configuration.cs).

---

### Level 03 — Core Use Cases
- **Detailed Guide**: [level-03-zero-allocation-aot.md](level-03-zero-allocation-aot.md)
- **Purpose**: Model the four fundamental messaging patterns in distributed event-driven systems.
- **Key APIs Demonstrated**:
  - `PublishAsync<T>` (1:N publish/subscribe with `MessagePublishOptions`).
  - `SendAsync<T>` (1:1 point-to-point command routing with `MessageSendOptions`).
  - `PublishBatchAsync<T>` (High-throughput bulk publication).
  - `SendBatchAsync<T>` (Bulk command transmission).
  - `MessageEnvelope<T>.Create` (Explicit carrier pairing payload with `TransportMessageMetadata`).
- **Reference Code**: [Level03_RealWorldUseCases.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level03_RealWorldUseCases.cs).

---

### Level 04 — Advanced Integration
- **Detailed Guide**: [level-04-advanced-integration.md](level-04-advanced-integration.md)
- **Purpose**: Bridge in-process domain events to the distributed bus and dynamic transport substitution.
- **Key APIs Demonstrated**:
  - `MessagingEventPublisher` bridging `IEventPublisher` (`EricksonLopez.Events.Contracts`).
  - `[PartitionKey]` attribute and dynamic runtime resolver extraction.
  - Direct dispatch via `IMessageDispatcher.DispatchAsync`.
- **Reference Code**: [Level04_AdvancedIntegration.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level04_AdvancedIntegration.cs).

---

### Level 05 — Background Processing & Lifecycle
- **Detailed Guide**: [level-05-background-processing-and-lifecycle.md](level-05-background-processing-and-lifecycle.md)
- **Purpose**: Master asynchronous hosted consumer startup, background processing, and graceful draining.
- **Key APIs Demonstrated**:
  - `MessagingConsumerHostedService`
  - `IMessageConsumer.DrainInFlightMessagesAsync`
  - `IMessageConsumer.StopReceivingAsync`
- **Reference Code**: [Level05_Processing.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level05_Processing.cs).

---

### Level 06 — Error Handling & Resilience
- **Detailed Guide**: [level-06-error-handling-and-resilience.md](level-06-error-handling-and-resilience.md)
- **Purpose**: Handle transient and fatal failures gracefully without uncaught exceptions or poison retry loops.
- **Key APIs Demonstrated**:
  - `Result.Failure(Error.Validation(...))` vs `Result.Failure(Error.Failure(...))`.
  - `RetryMiddleware` with exponential backoff and randomized full jitter.
  - `CircuitBreakerMiddleware` (state transitions: `Closed`, `Open`, `HalfOpen`).
  - `IDeadLetterQueue` and `DeadLetterReason.FromException`.
- **Reference Code**: [Level06_ErrorHandling.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level06_ErrorHandling.cs).

---

### Level 07 — Scalability & Performance
- **Detailed Guide**: [level-07-scalability-and-performance.md](level-07-scalability-and-performance.md)
- **Purpose**: Fine-tune throughput, concurrency limits, prefetch batching, and buffer utilization.
- **Key APIs Demonstrated**:
  - `MessageConsumerOptions`: `MaxConcurrency`, `PrefetchCount`, `UnhandledFailureAckResult`.
  - Zero-allocation payload serialization via `IBufferWriter<byte>`.
- **Reference Code**: [Level07_Scalability.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level07_Scalability.cs).

---

### Level 08 — Customization
- **Detailed Guide**: [level-08-customization.md](level-08-customization.md)
- **Purpose**: Implement custom pipeline interceptors, custom transport adapters, and custom serializers.
- **Key APIs Demonstrated**:
  - Custom `IMessageMiddleware` (`AuditMiddleware`).
  - Custom `IMessageTransport` implementation.
  - Custom `IMessageSerializer` with direct byte writer support.
- **Reference Code**: [Level08_Customization.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level08_Customization.cs).

---

### Level 09 — Broker Extensions
- **Detailed Guide**: [level-09-broker-extensions.md](level-09-broker-extensions.md)
- **Purpose**: Configure production cloud broker transport drivers.
- **Key APIs Demonstrated**:
  - `services.AddRabbitMqMessagingTransport(...)`
  - `services.AddKafkaMessagingTransport(...)`
  - `services.AddAzureServiceBusMessagingTransport(...)`
  - `services.AddAwsSqsMessagingTransport(...)`
- **Reference Code**: [Level09_DependencyInjection.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level09_DependencyInjection.cs).

---

### Level 10 — Enterprise Patterns
- **Detailed Guide**: [level-10-enterprise-patterns.md](level-10-enterprise-patterns.md)
- **Purpose**: OpenTelemetry observability, schema evolution, dynamic partitioning, and integration testing.
- **Key APIs Demonstrated**:
  - OpenTelemetry tracing and metrics: `AddMessagingInstrumentation()`.
  - Schema upcasting: `AddMessageUpcaster<TOld, TNew, TUpcaster>()`.
  - `IPartitionKeyResolver` dynamic partition resolution.
  - Deterministic in-memory testing via `InMemoryTestHarness`.
- **Reference Code**: [Level10_EnterpriseArchitecture.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level10_EnterpriseArchitecture.cs).

---

### Level 11 — Comprehensive Public API Coverage Gate
- **Detailed Guide**: [level-11-internals.md](level-11-internals.md)
- **Purpose**: Exercise all remaining overloads, claim lifecycle adapters, header guards, readiness checks, and internal dispatch mechanics.
- **Key APIs Demonstrated**:
  - `IDeferableMessageTransport.DeferRawAsync` & `ITransportReadinessCheck.CheckReadinessAsync`
  - `ReservedMessageHeaders` (`IsReserved`, `SanitizeAndSnapshot`) & `SecretRedactor.Sanitize`
  - `InMemoryMessageDeduplicationStore` & `IdempotencyStoreDeduplicationAdapter` (`TryAcquireClaimAsync`, `CompleteClaimAsync`, `ReleaseClaimAsync`)
  - `MiddlewarePipeline.BuildChain`, `IKnownMessageTypeRegistry.IsKnownMessageType`, and `DefaultMessageDispatcher.HandlerBinding`
- **Reference Code**: [Level11_ComprehensiveApiCoverage.cs](../../samples/EricksonLopez.Messaging.Showcase/Levels/Level11_ComprehensiveApiCoverage.cs).
