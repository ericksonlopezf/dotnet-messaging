# Frequently Asked Questions (FAQ) — EricksonLopez.Messaging

Frequently asked questions, architectural decisions, and integration guidance for `EricksonLopez.Messaging`.

---

## 1. Architecture & Design Rationale

### Why do message handlers return `ValueTask<Result>` instead of throwing exceptions?
Exceptions incur substantial CPU overhead when capturing stack traces, disrupt asynchronous task state machines, and obscure predictable control flow. Returning `Result` makes validation, business errors, and downstream failures explicit, type-safe, and deterministic. The messaging engine inspects `Result.IsFailure` to drive retry policies, dead-letter routing, and circuit breaker health statistics without paying exception unwinding costs.

### What is the recommended dependency injection lifetime for message handlers?
All `IMessageHandler<T>` implementations must be registered with **`Scoped`** lifetime via `services.AddMessageHandler<TMessage, THandler>()`. A new `IServiceScope` is created per incoming message batch or message instance. Registering handlers as `Singleton` or `Transient` violates architectural invariant `ELMSG004` and introduces concurrency race conditions or memory leak hazards.

### How does `EricksonLopez.Messaging` achieve zero-allocation message dispatch?
The dispatch pipeline leverages `ValueTask<Result>` for asynchronous handler invocations, object pooling for internal message context envelopes, and pre-compiled delegate invokers generated at compile time by Roslyn Source Generators (`EricksonLopez.Messaging.Generators`). This eliminates boxing of value types and avoids reflective `MethodInfo.Invoke` allocations on hot paths.

---

## 2. Integration & Operational Boundaries

### How are poison messages quarantined to prevent cascade consumer failure?
When message execution fails repeatedly and exhausts the configured retry budget, `EricksonLopez.Messaging` intercepts the failed envelope and routes it to a designated Dead-Letter Queue (DLQ). The message payload is annotated with failure metadata (timestamp, error code, exception message, source host) for offline forensic inspection, allowing healthy stream processing to proceed uninterrupted.

### Can I use multiple message brokers simultaneously in one application?
`IMessageTransport` is registered as a singleton for the host application's primary message broker. When integrating multiple distinct message brokers (e.g. RabbitMQ for inter-service commands and Apache Kafka for event stream ingestion), bounded context host modules or distinct microservice host workers should be configured separately.

### How do I unit test message handlers in isolation?
Use `EricksonLopez.Messaging.Testing` and `InMemoryTestHarness`. This test harness enables publishing test message envelopes in-memory and asserting against `harness.PublishedMessages` and `harness.ConsumedMessages` without requiring external broker daemons or Docker containers.

```csharp
using System;
using System.Text;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Testing;
using EricksonLopez.Messaging.Transport;
using Xunit;

public class OrderNotificationHandlerTests
{
    [Fact]
    public async Task PublishAndSubscribe_ValidOrderMessage_ConsumesSuccessfully()
    {
        await using var harness = new InMemoryTestHarness();
        await harness.SubscribeAsync(
            "orders.placed.v1",
            (payload, meta, ct) => ValueTask.FromResult(TransportAckResult.Ack),
            new TransportSubscriptionOptions());

        var metadata = TransportMessageMetadata.Create("orders.placed.v1");
        var payload = Encoding.UTF8.GetBytes("{\"orderId\":\"01900000-0000-7000-8000-000000000001\"}");
        await harness.PublishRawAsync("orders.placed.v1", payload, metadata);

        Assert.True(await harness.WaitUntilConsumedAsync("orders.placed.v1", TimeSpan.FromMilliseconds(200)));
        Assert.True(harness.ConsumedMessages.AnySucceeded("orders.placed.v1"));
    }
}
```
