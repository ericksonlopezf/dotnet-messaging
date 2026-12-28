# Level 00: Conceptual & Invariant Foundation

## 1. Overview & Problem Statement
In distributed cloud architectures, event-driven messaging across disparate message brokers (RabbitMQ, Kafka, Azure Service Bus, AWS SQS) introduces significant challenges:
- **Broker Lock-In**: Inconsistent abstractions force vendor-specific code into business domain layers.
- **Serialization Bottlenecks**: Heavy reflection-based serializers consume high CPU and heap allocations, breaking Native AOT trimming.
- **Exception-Driven Control Flow**: Throwing exceptions for domain validation rejections triggers costly CLR stack unwinds and poison retry storms.
- **Observability Gaps**: Missing or fragmented OpenTelemetry context propagation prevents end-to-end distributed tracing.

`EricksonLopez.Messaging` provides a **Unified, Zero-Allocation Messaging Backbone**:
- **Broker-Agnostic Abstractions**: Clean interface for publishing, subscribing, batching, deferral, and readiness probes.
- **100% Native AOT & Trimming Compliant**: Powered by `System.Text.Json` source generation (`MessagingIncrementalGenerator`) and zero-reflection dispatch.
- **Functional Control Flow (`ValueTask<Result>`)**: Explicit `Result` outcomes separate non-retryable validation errors from transient failures.
- **Native OpenTelemetry Instrumentation**: Distributed trace propagation following W3C Trace Context standards.

---

## 2. Messaging Pipeline Architecture

```mermaid
flowchart LR
    Producer["Event Producer"] --> Middleware["Message Middleware Pipeline"]
    Middleware --> Serializer["Source-Generated Serializer"]
    Serializer --> Transport["Broker Transport Adapter"]
    Transport -->|"RabbitMQ / Kafka / ASB / SQS"| Broker["Message Broker"]
    Broker --> ConsumerTransport["Broker Consumer"]
    ConsumerTransport --> Tracing["OpenTelemetry Activity Span"]
    Tracing --> Handler["Domain Event Handler"]
```

---

## 3. High-Level Comparison

| Capability | Traditional Reflection Buses | EricksonLopez.Messaging |
|---|---|---|
| **Native AOT Compatible** | Reflection-heavy (`MethodInfo.Invoke`) | **100% Native AOT** (`MessagingIncrementalGenerator` + `JsonSerializerContext`) |
| **Pipeline Memory Profile** | Heap-allocated tasks and closures | **`ValueTask<Result>` + `ObjectPool<MessageContext>`** |
| **Error Control Flow** | Exceptions for business rejections | **Functional `Result` / `Error`** (`ELMSG010`) |
| **OpenTelemetry Standard** | Custom adapters | **W3C TraceContext + Semantic Conventions v1.26+** |
