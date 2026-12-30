# NuGet Package Ecosystem & Developer Guide

This document describes the package ecosystem, Central Package Management (CPM), compatibility matrices, sample applications, and benchmark suites for `EricksonLopez.Messaging`.

---

## 1. Produced NuGet Packages

The solution produces 12 individual NuGet packages targeting `.NET 10.0` and `.NET Standard 2.0`:

| Package ID | Target Framework | IsPackable | Description |
| :--- | :--- | :---: | :--- |
| **`EricksonLopez.Messaging.Abstractions`** | `net10.0` | `true` | Pure contracts, interfaces, attributes, and transport metadata. |
| **`EricksonLopez.Messaging`** | `net10.0` | `true` | Core messaging engine: dispatcher, middleware pipeline, in-memory transport, and DI. |
| **`EricksonLopez.Messaging.Generators`** | `netstandard2.0` | `true` | Roslyn Incremental Generator for zero-reflection handler discovery and `JsonSerializerContext`. |
| **`EricksonLopez.Messaging.Analyzers`** | `netstandard2.0` | `true` | Roslyn Architectural Analyzers (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010`). |
| **`EricksonLopez.Messaging.RabbitMQ`** | `net10.0` | `true` | AMQP 0-9-1 transport driver for RabbitMQ. |
| **`EricksonLopez.Messaging.AzureServiceBus`** | `net10.0` | `true` | Azure Service Bus transport driver supporting Managed Identity, batching, and deferral. |
| **`EricksonLopez.Messaging.AwsSqs`** | `net10.0` | `true` | AWS SQS transport driver supporting Standard and FIFO queues. |
| **`EricksonLopez.Messaging.Kafka`** | `net10.0` | `true` | Apache Kafka transport driver with partition key routing and consumer groups. |
| **`EricksonLopez.Messaging.Events`** | `net10.0` | `true` | Integration bridge implementing `IEventPublisher` backed by messaging transports. |
| **`EricksonLopez.Messaging.Idempotency`** | `net10.0` | `true` | Distributed message deduplication adapter backed by `EricksonLopez.Idempotency.Abstractions`. |
| **`EricksonLopez.Messaging.OpenTelemetry`** | `net10.0` | `true` | OpenTelemetry Semantic Conventions v1.26+ tracing and metrics instrumentation. |
| **`EricksonLopez.Messaging.Testing`** | `net10.0` | `true` | Testing harness with `InMemoryTestHarness` and message tracking lists. |

---

## 2. Package Dependency Graph

```mermaid
graph TD
    Abstractions["EricksonLopez.Messaging.Abstractions (Pure Contracts)"]
    Core["EricksonLopez.Messaging (Core Engine)"]
    Generators["EricksonLopez.Messaging.Generators (Roslyn Generator)"]
    Analyzers["EricksonLopez.Messaging.Analyzers (Roslyn Analyzers)"]
    RabbitMQ["EricksonLopez.Messaging.RabbitMQ"]
    AzureSB["EricksonLopez.Messaging.AzureServiceBus"]
    AwsSqs["EricksonLopez.Messaging.AwsSqs"]
    Kafka["EricksonLopez.Messaging.Kafka"]
    Events["EricksonLopez.Messaging.Events"]
    Idempotency["EricksonLopez.Messaging.Idempotency"]
    OTel["EricksonLopez.Messaging.OpenTelemetry"]
    Testing["EricksonLopez.Messaging.Testing"]

    Core --> Abstractions
    RabbitMQ --> Core
    AzureSB --> Core
    AwsSqs --> Core
    Kafka --> Core
    OTel --> Core
    Testing --> Core
    Events --> Abstractions
    Idempotency --> Abstractions
```

---

## 3. Central Package Management (CPM) Dependencies

All package versions are centrally managed in `Directory.Packages.props`:

| Dependency Group | Package Name | Pinned Version | Consumed By |
| :--- | :--- | :--- | :--- |
| **Core & Extensions** | `Microsoft.Extensions.DependencyInjection.Abstractions` | `11.0.1` | Abstractions, Core, Transports, Events, Idempotency |
| | `Microsoft.Extensions.DependencyInjection` | `11.0.1` | Core, Sample, Benchmarks, Tests |
| | `Microsoft.Extensions.Logging.Abstractions` | `11.0.1` | Core, Transports, Events, Idempotency |
| | `Microsoft.Extensions.Logging` | `11.0.1` | Sample, Tests |
| | `Microsoft.Extensions.Logging.Console` | `11.0.1` | Sample |
| | `Microsoft.Extensions.Hosting.Abstractions` | `11.0.1` | Core |
| | `Microsoft.Extensions.Hosting` | `11.0.1` | Sample, Tests |
| | `Microsoft.Extensions.Options` | `11.0.1` | Core, Transports, Events, Idempotency |
| | `Microsoft.Extensions.Diagnostics.HealthChecks.Abstractions` | `11.0.1` | Core |
| | `Microsoft.Extensions.ObjectPool` | `11.0.1` | Core |
| | `EricksonLopez.Result` | `4.0.0` | Abstractions, Core, Tests |
| | `EricksonLopez.Events.Contracts` | `3.0.0` | Events, Events.Tests |
| | `EricksonLopez.Events.CloudEvents` | `3.0.0` | Events, Events.Tests |
| | `EricksonLopez.Idempotency.Abstractions` | `3.0.0` | Idempotency, Idempotency.Tests |
| **Brokers & Cloud** | `RabbitMQ.Client` | `7.3.1` | RabbitMQ |
| | `Azure.Messaging.ServiceBus` | `7.21.0` | AzureServiceBus |
| | `Azure.Identity` | `1.21.0` | AzureServiceBus |
| | `Confluent.Kafka` | `2.16.0` | Kafka |
| | `AWSSDK.SQS` | `4.1.100.2` | AwsSqs |
| **Observability** | `OpenTelemetry` | `1.22.0` | OpenTelemetry, Sample, Tests |
| | `OpenTelemetry.Api` | `1.22.0` | OpenTelemetry |
| | `OpenTelemetry.Extensions.Hosting` | `1.22.0` | OpenTelemetry, Sample |
| | `OpenTelemetry.Exporter.Console` | `1.22.0` | Sample |
| **Roslyn Tooling** | `Microsoft.CodeAnalysis.CSharp` | `5.9.0` | Analyzers, Generators, Tests |
| | `Microsoft.CodeAnalysis.Analyzers` | `5.9.0` | Analyzers, Generators |
| | `Microsoft.CodeAnalysis.Common` | `5.9.0` | Analyzers, Generators, Tests |
| **Build & SourceLink** | `Microsoft.SourceLink.GitHub` | `11.0.101` | All Packable Projects (`Directory.Build.props`) |
| **Testing & Benchmarks** | `Microsoft.NET.Test.Sdk` | `18.13.0` | All Test Projects |
| | `xunit` | `2.9.3` | All Test Projects |
| | `xunit.runner.visualstudio` | `4.0.2` | All Test Projects |
| | `coverlet.collector` | `10.1.1` | All Test Projects |
| | `AwesomeAssertions` | `9.6.0` | All Test Projects |
| | `NSubstitute` | `6.2.0` | All Test Projects |
| | `FsCheck.Xunit` | `3.6.1` | Messaging.Tests |
| | `BenchmarkDotNet` | `0.15.8` | Benchmarks |

---

## 4. Transport Feature Comparison Matrix

| Feature / Capability | In-Memory | RabbitMQ | Azure Service Bus | AWS SQS | Apache Kafka |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Publish (`PublishRawAsync`)** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| **Subscribe (`SubscribeAsync`)** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| **Batch Publishing (`IBatchMessageTransport`)** | :white_check_mark: | Sequential Fallback | :white_check_mark: (`ServiceBusMessageBatch`) | :white_check_mark: (`SendMessageBatch`) | Sequential Fallback |
| **Scheduled Deferral (`IDeferableMessageTransport`)** | :white_check_mark: | :x: | :white_check_mark: | :x: | :x: |
| **Partition Key Routing (`[PartitionKey]`)** | :white_check_mark: (Partitioned Channels) | `partition-key` Header | `PartitionKey` (+ `SessionId` opt-in) | `MessageGroupId` (`.fifo`) / Header | Record `Message.Key` |
| **Passwordless Auth (Managed Identity)** | N/A | TLS / AMQPS | :white_check_mark: | IAM Roles | SASL / TLS |
| **Dead-Letter Handling** | Via `IDeadLetterQueue` | `x-dead-letter-exchange` | Native `$DeadLetterQueue` + `IDeadLetterQueue` | Queue Redrive Policy + `IDeadLetterQueue` | Via `IDeadLetterQueue` + Offset Commit |
| **Native AOT Compatible** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :x: *(Confluent.Kafka librdkafka C-binding)* |

---

## 5. Sample Application

The repository includes a runnable progressive showcase in `samples/EricksonLopez.Messaging.Showcase`:

```bash
# Run all 12 levels of the progressive showcase application
dotnet run --project samples/EricksonLopez.Messaging.Showcase/EricksonLopez.Messaging.Showcase.csproj -- --all
```

### Highlights Demonstrated in Sample:
1. Registration of messaging pipeline with `AddMessaging()`.
2. Manual and source-generated handler registration with `AddMessageHandler<T, H>()`.
3. OpenTelemetry distributed tracing with console exporter.
4. Typed message publishing and async scoped handler execution.

---

## 6. Benchmarks Suite

The benchmark project lives in `benchmarks/EricksonLopez.Messaging.Benchmarks` and measures memory allocations and execution latency across dispatch hot paths using BenchmarkDotNet:

```bash
# Execute benchmarks in Release configuration
dotnet run --project benchmarks/EricksonLopez.Messaging.Benchmarks/EricksonLopez.Messaging.Benchmarks.csproj -c Release
```

### Measured Invariants:
- **Low-Allocation Dispatch**: Verifies `ValueTask<Result>` hot-path and `ConcurrentDictionary` O(1) handler lookup via `DefaultMessageDispatcher`.
- **Serialization Throughput**: Evaluates `NativeAotJsonSerializer` speed against reflection-based alternatives.
