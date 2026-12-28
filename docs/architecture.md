# EricksonLopez.Messaging — Architecture Blueprint & Technical Diagrams

## 1. System Overview & Core Tenets

`EricksonLopez.Messaging` is a Native AOT-first distributed messaging and publish/subscribe framework for `.NET 10` services. It prioritizes **Native AOT compilation**, **low-allocation hot paths**, and **functional error handling** via `Result` (`EricksonLopez.Result`).

The guiding architectural tenets of the ecosystem are:
1. **Clean Layer Isolation**: Domain models and application services remain 100% agnostic of physical broker topologies, exchange types, and partition routing mechanics.
2. **Zero Runtime Reflection (Native AOT First)**: Handler discovery, invocation dispatching, and JSON serialization are resolved at compile time using Roslyn Incremental Generators (`MessagingIncrementalGenerator`) and `JsonSerializerContext`.
3. **Functional Flow Control (`Result`)**: Elimination of exceptions for expected business rejections or validation failures, preventing expensive CLR stack unwinds on hot consumer loops.
4. **Two-Way Interceptor Pipeline**: Composable Russian-doll middleware pipeline for cross-cutting concerns: resilience, deduplication, auditing, distributed tracing, and contract schema evolution.
5. **High Performance & Minimal Allocations**: Pervasive utilization of `ValueTask<Result>`, `ReadOnlyMemory<byte>`, `ObjectPool<MessageContext>`, and zero-copy `IBufferWriter<byte>` pipelines.
6. **Native Observability**: Built-in adherence to OpenTelemetry Semantic Conventions v1.26+ via dedicated `ActivitySource`, `Meter`, and `ITransportReadinessCheck` probes.

---

## 2. Official Architectural Blueprints

### 2.1 Diagram 1: System Overview Architecture

```mermaid
flowchart TD
    subgraph ClientApp["Application / Domain Layer"]
        DomainLogic["Business Logic / Domain Events"]
        PubClient["IMessagePublisher (Publish / Send / Batch)"]
        DomainLogic --> PubClient
    end

    subgraph CoreEngine["EricksonLopez.Messaging (Core Engine)"]
        Serializer["IMessageSerializer (NativeAotJsonSerializer)"]
        Dispatcher["IMessageDispatcher (DefaultMessageDispatcher)"]
        ConsumerEngine["IMessageConsumer (MessageConsumer)"]
        HostedSvc["MessagingConsumerHostedService (BackgroundService)"]
        PipelineEngine["MiddlewarePipeline (Interceptor Chain)"]
        DedupEngine["IMessageIdempotencyLifecycleStore"]
    end

    subgraph TransportAdapters["Pluggable Transport Adapters (IMessageTransport)"]
        Mem["InMemoryMessageTransport (System.Threading.Channels)"]
        RMQ["RabbitMqMessageTransport (AMQP 0-9-1)"]
        Kafka["KafkaMessageTransport (Partitioned Stream Client)"]
        ASB["AzureServiceBusMessageTransport (Queues, Topics & Batches)"]
        SQS["AwsSqsMessageTransport (Standard / FIFO & Polling)"]
    end

    subgraph ExternalBrokers["Physical Brokers / Cloud Services"]
        CloudRMQ["RabbitMQ Cluster"]
        CloudKafka["Apache Kafka Cluster"]
        CloudASB["Azure Service Bus"]
        CloudSQS["AWS SQS / LocalStack"]
    end

    PubClient --> Serializer
    PubClient --> TransportAdapters
    HostedSvc --> ConsumerEngine
    ConsumerEngine --> TransportAdapters
    ConsumerEngine --> DedupEngine
    ConsumerEngine --> PipelineEngine
    PipelineEngine --> Dispatcher

    RMQ <--> CloudRMQ
    Kafka <--> CloudKafka
    ASB <--> CloudASB
    SQS <--> CloudSQS
```

---

### 2.2 Diagram 2: Cardinal Messaging Execution Flow

```mermaid
flowchart LR
    App["Publisher Application"] -->|"1. PublishAsync()"| Pub["MessagePublisher"]
    Pub -->|"2. Serialize&lt;T&gt;()"| Ser["NativeAotJsonSerializer"]
    Ser -->|"3. ReadOnlyMemory&lt;byte&gt;"| TransPub["IMessageTransport"]
    TransPub -->|"4. Network Frame"| Broker["Message Broker"]
    Broker -->|"5. Delivery Callback"| TransSub["SubscribeAsync()"]
    TransSub -->|"6. Raw Frame Delivery"| Con["MessageConsumer"]
    Con -->|"7. Pipeline Execution"| Pipe["MiddlewarePipeline"]
    Pipe -->|"8. Scoped Dispatch"| Disp["DefaultMessageDispatcher"]
    Disp -->|"9. Invocation"| Handler["IMessageHandler&lt;T&gt;"]
    Handler -->|"10. ValueTask&lt;Result&gt;"| Ack["TransportAckResult"]
    Ack -->|"11. Ack / NackRequeue / DeadLetter"| Broker
```

---

### 2.3 Diagram 3: End-to-End Publish and Consume Sequence

```mermaid
sequenceDiagram
    autonumber
    actor App as Application
    participant Pub as MessagePublisher
    participant Ser as NativeAotJsonSerializer
    participant Trans as IMessageTransport
    participant Broker as Broker / Queue
    participant Con as MessageConsumer
    participant Pipe as MiddlewarePipeline
    participant Disp as DefaultMessageDispatcher
    participant Scope as IServiceScope
    participant Handler as "IMessageHandler<T>"

    App->>Pub: "PublishAsync<T>(message, options, ct)"
    Pub->>Ser: "Serialize<T>(message)"
    Ser-->>Pub: "ReadOnlyMemory<byte>"
    Note over Pub: "Synthesize TransportMessageMetadata (UUIDv7, TraceParent, PartitionKey)"
    Pub->>Trans: "PublishRawAsync(dest, payload, metadata, ct)"
    Trans->>Broker: "Transmit network frame"
    Broker-->>Trans: "Publish acknowledgement"
    Trans-->>Pub: "Result.Success()"
    Pub-->>App: "Result.Success()"

    Note over Broker,Con: "Asynchronous Consumption Cycle"
    Broker->>Con: "Deliver raw message frame"
    Con->>Pipe: "ExecuteAsync(context, terminal, ct)"
    Pipe->>Disp: "DispatchAsync(type, payload, metadata, ct)"
    Disp->>Scope: "CreateScope()"
    Disp->>Handler: "HandleAsync(message, context, ct)"
    Handler-->>Disp: "ValueTask<Result>"
    Disp-->>Pipe: "Result"
    Pipe-->>Con: "Result"
    alt Result.IsSuccess
        Con->>Broker: "TransportAckResult.Ack"
    else Result.IsFailure (transient/retryable)
        Con->>Broker: "TransportAckResult.NackRequeue"
    else Result.IsFailure (fatal/poison/invalid)
        Con->>Broker: "TransportAckResult.DeadLetter"
    end
```

---

### 2.4 Diagram 4: Consumer & Circuit Breaker State Machines

```mermaid
stateDiagram-v2
    state "MessageConsumer Lifecycle" as ConsumerLifecycle {
        [*] --> Stopped : "Instantiation"
        Stopped --> Initializing : "StartAsync(ct)"
        Initializing --> Receiving : "SubscribeAsync() on transport"
        Receiving --> Draining : "StopReceivingAsync()"
        Draining --> Stopped : "DrainInFlightMessagesAsync() (inFlight == 0)"
        Stopped --> Disposed : "DisposeAsync()"
    }

    state "Circuit Breaker State Machine" as CircuitBreakerSM {
        [*] --> Closed : "Initial Normal State"
        Closed --> Closed : "Handler execution succeeds"
        Closed --> Open : "Consecutive failures >= FailureThreshold (SamplingDuration)"
        Open --> Open : "Incoming messages fast-fail immediately"
        Open --> HalfOpen : "BreakDuration expires (TimeProvider)"
        HalfOpen --> Closed : "Probe message succeeds"
        HalfOpen --> Open : "Probe message fails"
    }
```

---

### 2.5 Diagram 5: Package and Component Dependencies (All 12 Packages)

```mermaid
flowchart TD
    subgraph AbstractionsLayer["Layer 0: Pure Contracts"]
        Abs["EricksonLopez.Messaging.Abstractions"]
    end

    subgraph CoreEngineLayer["Layer 1: Core Messaging Engine"]
        Core["EricksonLopez.Messaging"]
    end

    subgraph TransportAdaptersLayer["Layer 2: Transport Infrastructure Drivers"]
        RabbitMQ["EricksonLopez.Messaging.RabbitMQ"]
        Kafka["EricksonLopez.Messaging.Kafka"]
        ASB["EricksonLopez.Messaging.AzureServiceBus"]
        AwsSqs["EricksonLopez.Messaging.AwsSqs"]
    end

    subgraph ExtensionsLayer["Layer 3: Integration, Idempotency & Observability"]
        Events["EricksonLopez.Messaging.Events"]
        Idemp["EricksonLopez.Messaging.Idempotency"]
        OTel["EricksonLopez.Messaging.OpenTelemetry"]
        Testing["EricksonLopez.Messaging.Testing"]
    end

    subgraph RoslynLayer["Compile-Time Roslyn Tooling (netstandard2.0)"]
        Generators["EricksonLopez.Messaging.Generators"]
        Analyzers["EricksonLopez.Messaging.Analyzers"]
    end

    Core --> Abs
    RabbitMQ --> Core
    Kafka --> Core
    ASB --> Core
    AwsSqs --> Core
    Events --> Abs
    Idemp --> Abs
    OTel --> Core
    Testing --> Core
    Generators -.->|"Generates AOT invokers for"| Core
    Analyzers -.->|"Enforces rules on"| Abs
```

---

### 2.6 Diagram 6: Russian-Doll Middleware Pipeline

```mermaid
flowchart TD
    MsgIn["Incoming Raw Message Frame"] --> M1["1. TracingMiddleware (W3C traceparent + Activity)"]
    M1 --> M2["2. LoggingMiddleware (Structured logs & elapsed ms)"]
    M2 --> M3["3. ExceptionHandlingMiddleware (Result.Failure translation)"]
    M3 --> M4["4. MessageDeduplicationMiddleware (IMessageIdempotencyLifecycleStore)"]
    M4 --> M5["5. CircuitBreakerMiddleware (Fast-fail when Open)"]
    M5 --> M6["6. RetryMiddleware (Exponential backoff + full jitter)"]
    M6 --> M7["7. HandlerTimeoutMiddleware (Linked CancellationTokenSource)"]
    M7 --> M8["8. MessageUpcastingMiddleware (Legacy V1 to V2 transformation)"]
    M8 --> M9["9. Custom Middleware (e.g., AuditMiddleware)"]
    M9 --> Terminal["Terminal Invoker: DefaultMessageDispatcher.DispatchAsync()"]
    Terminal --> Business["Invocation: IMessageHandler&lt;T&gt;.HandleAsync()"]
```

---

### 2.7 Diagram 7: Concurrency Control, Prefetching & Backpressure

```mermaid
flowchart TD
    subgraph TransportBuffer["Broker Delivery & Transport Concurrency"]
        BrokerStream["Message Stream / Queue"] -->|"PrefetchCount / MaxConcurrency"| TransportConcurrency["Transport Concurrency Limiter (Partitioned Channels / SemaphoreSlim)"]
    end

    subgraph ConsumerTracking["Consumer In-Flight Tracking (MessageConsumer)"]
        TransportConcurrency --> InFlightInc["Interlocked.Increment(ref _inFlightCount)"]
        InFlightInc --> ScopeCreation["using var scope = _scopeFactory.CreateScope()"]
    end

    subgraph DispatchExecution["Dispatch & Batching"]
        ScopeCreation --> SingleOrBatch{"Batch Operation?"}
        SingleOrBatch -->|"No"| SingleDispatch["DefaultMessageDispatcher.DispatchAsync()"]
        SingleOrBatch -->|"Yes"| BatchDispatch["DefaultMessageDispatcher.DispatchBatchAsync(MessageDispatchItem[])"]
        SingleDispatch --> ExecuteSingle["Execute Handler within Scoped DI"]
        BatchDispatch --> ExecuteBatch["Execute Batch Items in Sequence"]
    end

    subgraph DrainSignaling["Completion & Graceful Drain Signaling"]
        ExecuteSingle --> InFlightDec["Interlocked.Decrement(ref _inFlightCount)"]
        ExecuteBatch --> InFlightDec
        InFlightDec -->|"If 0 & Stopping"| SignalDrain["Signal _drainTcs.TrySetResult()"]
    end
```

---

### 2.8 Diagram 8: Error Handling, Resilience & Dead-Letter Routing

```mermaid
flowchart TD
    Start["Handler Returns Result"] --> Check{"Result.IsSuccess?"}
    Check -->|"Yes"| Ack["TransportAckResult.Ack (Deleted from broker)"]

    Check -->|"No"| EvaluateFailure{"Evaluate Error Type"}

    EvaluateFailure -->|"Transient / Retryable"| RetryEval{"Retries remaining in RetryMiddleware?"}
    RetryEval -->|"Yes"| Delay["Compute Exponential Delay + Jitter (TimeProvider)"]
    Delay --> ReExecute["Re-execute Handler"]
    ReExecute --> Check

    RetryEval -->|"Exhausted"| CircuitEval{"Trip Circuit Breaker?"}
    CircuitEval -->|"Yes"| RecordFailure["Increment Circuit Failure Counter"]
    RecordFailure --> NackDecision{"Redelivery Policy?"}
    NackDecision -->|"Requeue on Broker"| NackRequeue["TransportAckResult.NackRequeue"]
    NackDecision -->|"Route to DLQ"| DLQFlow

    EvaluateFailure -->|"Fatal / Validation / Poison"| DLQFlow

    subgraph DLQFlow["Dead-Letter Queue Flow"]
        DLQReason["DeadLetterReason (ReasonCode, Description, Exception, Timestamp)"]
        DLQReason --> HasCustomDLQ{"Custom IDeadLetterQueue Registered?"}
        HasCustomDLQ -->|"Yes"| ForwardDLQ["IDeadLetterQueue.ForwardToDeadLetterAsync()"]
        HasCustomDLQ -->|"No"| BrokerDLQ["TransportAckResult.DeadLetter"]
        ForwardDLQ --> BrokerDLQ
    end
```

---

## 3. Distributed Systems Invariants & Native AOT Boundaries

| Invariant Axis | Guaranteed Contract (`EricksonLopez.Messaging`) |
|---|---|
| **(a) Preconditions** | Non-null `IMessage` with `[MessageType]` (`ELMSG002`), non-whitespace destination, compile-time `JsonSerializerContext` registration (no reflection fallback), `Scoped` handler lifetime (`ELMSG004`), and sanitized custom headers via `ReservedMessageHeaders`. |
| **(b) Consistency Boundary** | Outbound publish and broker subscription deliver **`at-least-once`** semantics (`ADR-004`, `ADR-011` — pair with `EricksonLopez.Outbox` for DB transaction atomicity). `EricksonLopez.Messaging.Idempotency` provides **effectively-once** lease-fenced deduplication (`OwnerToken` + `ConcurrencyVersion`). |
| **(c) Failure Model** | Invalid API arguments throw guard exceptions; pipeline and handler paths return `ValueTask<Result>` translated into `TransportAckResult.Ack`, `TransportAckResult.NackRequeue`, or `TransportAckResult.DeadLetter` (`SecretRedactor` sanitizes sensitive errors). |
| **(d) Temporal & Lease Semantics** | Full-jitter exponential retry (`RetryMiddleware`), circuit sampling/break windows (`CircuitBreakerOptions`), linked handler deadlines (`HandlerTimeoutOptions`), deferred scheduling (`IDeferableMessageTransport`), and idempotency `Expiration` + `RetentionBuffer` all operate against `TimeProvider`. |
| **(e) Safety & Liveness** | **Safety**: `System.Threading.Lock`, contiguous Kafka offset watermarks (`PartitionOffsetTracker`), bounded LRU deduplication, and `OwnerToken` fencing prevent data corruption. **Liveness**: Bounded channel backpressure, isolated `IServiceScope` per dispatch, and graceful `DrainInFlightMessagesAsync` preserve throughput and clean shutdowns. |

> **Native AOT & Trimming Boundary**: **9 of 10** runtime packages (`net10.0`) enforce `IsAotCompatible=true` and `EnableTrimAnalyzer=true` (verified by `tests/EricksonLopez.Messaging.AotSmokeTest`); `EricksonLopez.Messaging.Kafka` explicitly declares `IsAotCompatible=false` due to `Confluent.Kafka` (`librdkafka`) native interop, while `Generators` and `Analyzers` target `netstandard2.0`.
