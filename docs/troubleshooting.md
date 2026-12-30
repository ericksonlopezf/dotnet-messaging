# Troubleshooting & Diagnostics — EricksonLopez.Messaging

Operational troubleshooting guides, error codes, Roslyn analyzer diagnostic rules, and mitigation steps for `EricksonLopez.Messaging`.

---

## 1. Common Runtime Error Codes

### `Messaging.HandlerNotFound`
- **Symptom**: Message is delivered from transport but rejected with unhandled message error.
- **Root Cause**: The received message header contains a `MessageType` string for which no matching `IMessageHandler<T>` is registered in the DI container.
- **Mitigation**:
  1. Confirm `services.AddMessageHandler<TMessage, THandler>()` or `services.AddGeneratedMessagingHandlers()` is invoked during startup.
  2. Verify that the `[MessageType("...")]` identifier on the producer assembly strictly matches the consumer message contract.

---

### `Messaging.CircuitBreaker.Open`
- **Symptom**: Incoming messages are immediately short-circuited and returned with `TransportAckResult.NackRequeue` (requeued/abandoned for deferred redelivery rather than Dead-Letter Queue) without invoking handler delegates.
- **Root Cause**: The handler has accumulated consecutive failures exceeding `FailureThreshold` in `CircuitBreakerOptions`.
- **Mitigation**:
  1. Inspect downstream dependency telemetry (database locks, external HTTP API outages).
  2. The circuit breaker automatically transitions to `HalfOpen` after `BreakDuration` (default: 30 seconds) and recovers upon the first successful operation.

---

### `Messaging.Handler.Timeout`
- **Symptom**: Handler execution is interrupted with cancellation requested.
- **Root Cause**: Processing exceeded the timeout configured in `HandlerTimeoutOptions`.
- **Mitigation**:
  1. Adjust timeout budget using `options.AddHandlerTimeout(TimeSpan.FromSeconds(30))`.
  2. Ensure all asynchronous calls inside `HandleAsync` observe the supplied `CancellationToken`.

---

### `Messaging.DeserializationFailed`
- **Symptom**: Consumer receives binary message envelope but fails before handler execution.
- **Root Cause**: The incoming JSON payload cannot be deserialized into the target message contract, or the message type is missing from the Native AOT `JsonSerializerContext`.
- **Mitigation**:
  1. For Native AOT deployments, reference `EricksonLopez.Messaging.Generators` and declare types with `[JsonSerializable]`.
  2. Verify all properties have public getters and setters or `init` accessors supported by `System.Text.Json`.

---

## 2. Roslyn Analyzer Rules Reference

The Roslyn diagnostic analyzer `EricksonLopez.Messaging.Analyzers` evaluates messaging code at compile time:

| Rule ID | Severity | Cause | Recommended Resolution |
| :--- | :---: | :--- | :--- |
| **`ELMSG002`** | `Error` | Message type missing `[MessageType]` attribute | Add `[MessageType("contract.identifier.v1")]` to the `IMessage` record. |
| **`ELMSG004`** | `Error` | Handler registered with invalid lifetime (Singleton/Transient) | Register handlers strictly with `Scoped` lifetime (`services.AddMessageHandler`). |
| **`ELMSG005`** | `Error` | Message contract references Domain entity types | Use primitive types, value objects, records, or DTOs exclusively. |
| **`ELMSG008`** | `Error` | Synchronous blocking (`.Result`, `.Wait()`) in handler | Replace synchronous blocking calls with non-blocking `await`. |
| **`ELMSG010`** | `Error` | `HandleAsync` does not return `ValueTask<Result>` | Update handler signature to return `ValueTask<Result>`. |

### ELMSG002

**Rule:** Every `IMessage` contract must declare `[MessageType("...")]` (`MessageTypeAttributeAnalyzer`).

```csharp
// Non-compliant (triggers ELMSG002):
// public sealed record OrderCreated(Guid OrderId) : IMessage;

// Compliant:
[MessageType("orders.order-created.v1")]
public sealed record OrderCreated(Guid OrderId) : IMessage;
```

### ELMSG004

**Rule:** `IMessageHandler<TMessage>` implementations must be registered with `Scoped` lifetime (`InvalidHandlerLifetimeAnalyzer`).

```csharp
// Non-compliant (triggers ELMSG004):
// services.AddSingleton<IMessageHandler<OrderCreated>, OrderCreatedHandler>();
// services.AddTransient<IMessageHandler<OrderCreated>, OrderCreatedHandler>();

// Compliant:
services.AddMessageHandler<OrderCreated, OrderCreatedHandler>();
```

### ELMSG005

**Rule:** Distributed message contracts must not reference domain entities or aggregate roots (`DomainBoundaryAnalyzer`).

```csharp
// Non-compliant (triggers ELMSG005):
// [MessageType("orders.created.v1")]
// public sealed record OrderCreated(OrderAggregate Order) : IMessage;

// Compliant: use primitives, value objects, or flat DTOs
[MessageType("orders.created.v1")]
public sealed record OrderCreated(Guid OrderId, decimal TotalAmount) : IMessage;
```

### ELMSG008

**Rule:** Message handlers must not block synchronously via `.Result`, `.Wait()`, or `.GetAwaiter().GetResult()` (`HandlerAsyncAnalyzer`).

```csharp
// Non-compliant (triggers ELMSG008):
// var data = repository.GetAsync(id, cancellationToken).Result;

// Compliant:
var data = await repository.GetAsync(id, cancellationToken);
```

### ELMSG010

**Rule:** Handler `HandleAsync` methods must return `ValueTask<Result>` (`HandlerMustReturnResultAnalyzer`).

```csharp
// Non-compliant (triggers ELMSG010):
// public Task HandleAsync(OrderCreated message, MessageContext context, CancellationToken ct) => Task.CompletedTask;

// Compliant:
public ValueTask<Result> HandleAsync(OrderCreated message, MessageContext context, CancellationToken ct = default)
    => ValueTask.FromResult(Result.Success());
```

---

## 3. Operational Telemetry & Health Checks

- **Metrics**: Monitor `messaging.receive.messages`, `messaging.failed.messages`, `messaging.deduplicated.messages`, and `messaging.dead_letter.messages` counters in the OpenTelemetry collector (`MeterName = "EricksonLopez.Messaging"`).
- **Tracing**: Follow the distributed trace propagated via `traceparent` metadata headers across service boundaries.
- **Connection Outages**: The transport daemon automatically initiates exponential reconnect with backoff when the message broker connection drops.
