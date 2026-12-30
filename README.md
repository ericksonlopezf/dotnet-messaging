# EricksonLopez.Messaging

High-performance, low-allocation (zero-allocation pipeline composition), Native AOT-first distributed messaging and pub/sub ecosystem for modern .NET 10.

[![CI](https://img.shields.io/github/actions/workflow/status/ericksonlopezf/dotnet-messaging/ci.yml?branch=main&style=for-the-badge&logo=githubactions&logoColor=white&label=CI)](https://github.com/ericksonlopezf/dotnet-messaging/actions)
[![Coverage](https://img.shields.io/codecov/c/github/ericksonlopezf/dotnet-messaging?style=for-the-badge&logo=codecov&logoColor=white)](https://codecov.io/gh/ericksonlopezf/dotnet-messaging)
[![Quality Gate](https://img.shields.io/sonar/quality_gate/ericksonlopezf_dotnet-messaging?server=https%3A%2F%2Fsonarcloud.io&style=for-the-badge&logo=sonarcloud&logoColor=white)](https://sonarcloud.io/summary/new_code?id=ericksonlopezf_dotnet-messaging)
[![Mutation Score](https://img.shields.io/badge/Mutation_Score-%E2%89%A595%25-brightgreen?style=for-the-badge&logo=stryker&logoColor=white)](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/ci-cd-and-quality.md#2-quality-gates--thresholds)
[![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging?style=for-the-badge&logo=nuget&logoColor=white&color=512BD4)](https://www.nuget.org/packages/EricksonLopez.Messaging)
[![NuGet Downloads](https://img.shields.io/nuget/dt/EricksonLopez.Messaging?style=for-the-badge&logo=nuget&logoColor=white&color=004880)](https://www.nuget.org/packages/EricksonLopez.Messaging)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg?style=for-the-badge)](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/LICENSE)
[![.NET](https://img.shields.io/badge/.NET_10-512BD4?style=for-the-badge&logo=dotnet&logoColor=white)](https://dotnet.microsoft.com)
[![NativeAOT](https://img.shields.io/badge/NativeAOT-Compatible-brightgreen?style=for-the-badge)](https://learn.microsoft.com/en-us/dotnet/core/deploying/native-aot)

---

**`EricksonLopez.Messaging`** is a Native AOT-first distributed messaging and publish/subscribe framework for `.NET 10` services. Featuring functional error railway flow control via `EricksonLopez.Result`, compile-time zero-reflection dispatch via Roslyn Source Generators, compile-time architectural rule enforcement via Roslyn Analyzers, and native OpenTelemetry semantic tracing, it provides a unified, low-allocation abstraction across enterprise message brokers including RabbitMQ, Azure Service Bus, AWS SQS, Apache Kafka, and In-Memory channels without vendor lock-in.

---

## Table of Contents

- [What Problem It Solves](#-what-problem-it-solves)
- [Key Features](#-key-features)
- [Ecosystem](#-ecosystem)
- [Documentation](#-documentation)
  - [Step-by-Step Interactive Showcase (Levels 00 to 11)](#-step-by-step-interactive-showcase-levels-00-to-11)
  - [Technical Reference & Architecture Guides](#-technical-reference--architecture-guides)
- [Installation](#-installation)
- [Quick Start](#-quick-start)
- [Core Use Cases](#-core-use-cases)
  - [Use Case 1: Clean Architecture Message Consumer with Functional Result](#use-case-1-clean-architecture-message-consumer-with-functional-result)
  - [Use Case 2: Multi-Step Resiliency Pipeline with Circuit Breaker & Retry](#use-case-2-multi-step-resiliency-pipeline-with-circuit-breaker--retry)
  - [Use Case 3: High-Throughput Batch Publishing](#use-case-3-high-throughput-batch-publishing)
  - [Use Case 4: Schema Evolution via Transparent Message Upcasting](#use-case-4-schema-evolution-via-transparent-message-upcasting)
  - [Use Case 5: Domain Events to Distributed Message Bridge](#use-case-5-domain-events-to-distributed-message-bridge)
  - [Use Case 6: Custom Context & Tenant Validation Middleware](#use-case-6-custom-context--tenant-validation-middleware)
- [Configuration & Integrations](#-configuration--integrations)
  - [Transport Drivers](#transport-drivers)
  - [OpenTelemetry Tracing & Metrics](#opentelemetry-tracing--metrics)
  - [Domain Events Integration Bridge](#domain-events-integration-bridge)
  - [Roslyn Diagnostic Analyzers](#roslyn-diagnostic-analyzers)
- [Testing & Quality](#-testing--quality)
- [Performance Benchmarks](#-performance-benchmarks)
- [Compatibility & Technical Matrix](#-compatibility--technical-matrix)
- [Architecture & Design Principles](#-architecture--design-principles)
- [Best Practices & Anti-Patterns](#-best-practices--anti-patterns)
- [Troubleshooting & Common Pitfalls](#-troubleshooting--common-pitfalls)
- [Part of the EricksonLopez Ecosystem](#-part-of-the-ericksonlopez-ecosystem)
- [Contributing](#-contributing)
- [License](#-license)

---

## 🎯 What Problem It Solves

### The Traditional Dilemmas & Anti-Patterns

1. **The Heavy Toll of Runtime Reflection & JIT Lookups**: Traditional messaging frameworks rely heavily on dynamic assembly scanning (`AppDomain.GetAssemblies()`), runtime reflection (`MethodInfo.Invoke`), and dynamic code emission. This incurs severe cold-start latency, causes heap allocations on the message dispatch hot path, and completely breaks **Native AOT compilation and trimming**.
2. **Exception-Driven Control Flow & Poison Retries**: Using exceptions for expected business validation or domain rejections forces expensive CLR stack unwinds, degrades consumer throughput, and triggers accidental retry storms when broker infrastructure treats domain rejections as transient network faults.
3. **Leaky Broker Abstractions & Domain Pollution**: Infrastructure-specific mechanics (such as RabbitMQ exchange routing keys, Kafka partition offsets, or Azure Service Bus lock tokens) frequently leak into domain contracts, binding domain logic to a specific cloud or broker vendor.
4. **Cascading Outages in Distributed Topologies**: Downstream service degradation quickly exhausts consumer worker threads and connection pools in the absence of fast-failing circuit breakers, bounded handler timeouts, and jittered exponential backoffs.
5. **Observability Gaps in Asynchronous Pipelines**: Distributed trace propagation across heterogeneous message transports is often fragmented or missing, impeding end-to-end telemetry and root-cause analysis across distributed microservices.

### How `EricksonLopez.Messaging` Solves This

- **Zero-Reflection Native AOT Execution**: Roslyn Incremental Generators (`MessagingIncrementalGenerator`) discover handlers at compile time, generating strongly typed dispatch delegates and `JsonSerializerContext` metadata for 100% Native AOT trimming safety.
- **Functional Error Handling via `ValueTask<Result>`**: Handlers return explicit `Result` values (`EricksonLopez.Result`). Non-retryable business validation errors are acknowledged and routed cleanly without exception overhead, while transient failures trigger structured retries.
- **Strict Clean Architecture Boundary**: Message contracts are pure immutable records implementing `IMessage` decorated with `[MessageType("...")]`. Domain aggregates remain completely insulated from broker mechanics ([ADR-001](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-001-definition-and-scope.md), [ADR-002](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-002-messaging-vs-eventbus.md)).
- **Integrated Two-Way Resiliency Pipeline**: A robust middleware chain provides fast-failing Circuit Breakers, linked CancellationToken execution timeouts, exponential retry policies with full-jitter randomization (`Random.Shared`), and schema upcasting.
- **Native OpenTelemetry Semantic Instrumentation**: W3C `traceparent` headers and OpenTelemetry Semantic Conventions v1.26+ are automatically propagated and measured across all supported brokers.

---

## ⚡ Key Features

- ⚡ **Zero-Reflection & Native AOT First**: Native AOT & trimming compliant (`<IsAotCompatible>true</IsAotCompatible>`) across 9 of 10 runtime packages (with explicit `IsAotCompatible=false` on `Kafka` due to `librdkafka` native interop, plus `netstandard2.0` Roslyn tooling).
- 🛡️ **Functional Railway Control Flow**: Handlers return value-typed `ValueTask<Result>`, eliminating CPU-intensive exception stack traces on hot execution paths.
- 🔄 **Two-Way Resiliency Middleware Pipeline**: Composable pipeline featuring Circuit Breaker (`Closed`, `Open`, `HalfOpen`), Handler Timeouts, Exponential Backoff with Jitter, Exception Translation, and Schema Upcasting.
- 🔌 **Pluggable Multi-Broker Architecture**: Unified abstraction supporting In-Memory (`System.Threading.Channels`), RabbitMQ (AMQP 0-9-1), Azure Service Bus, AWS SQS, and Apache Kafka.
- 📦 **High-Throughput Native Batching**: `IBatchMessageTransport` optimizes network roundtrips with transport-native batching (e.g., `ServiceBusMessageBatch`).
- ⏳ **Scheduled Message Deferral**: `IDeferableMessageTransport` enables non-blocking delayed redelivery and scheduled publication.
- 🧬 **Message Schema Upcasting**: Transparently transform legacy message payloads into modern contracts before handler dispatch via `IMessageUpcaster<TOld, TNew>`.
- 📊 **Out-of-the-Box Observability**: W3C TraceContext context propagation and OpenTelemetry metrics (`MessagesPublished`, `MessagesReceived`, `MessagesFailed`, `ProcessingDuration`).
- 🔍 **Roslyn Diagnostic Analyzers**: Real-time compile-time enforcement of architectural invariants (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010`).
- 🧪 **Enterprise Testing Harness**: Built-in `InMemoryTestHarness`, `PublishedMessageList`, and `ConsumedMessageList` for fast, deterministic integration testing without external broker dependencies.

---

## 📦 Ecosystem

| Package | Version | Description |
| :--- | :--- | :--- |
| [`EricksonLopez.Messaging.Abstractions`](https://www.nuget.org/packages/EricksonLopez.Messaging.Abstractions) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Abstractions?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Abstractions) | Pure contracts, interfaces (`IMessage`, `IMessagePublisher`, `IMessageConsumer`, `IMessageHandler<T>`), attributes, and metadata. |
| [`EricksonLopez.Messaging`](https://www.nuget.org/packages/EricksonLopez.Messaging) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging) | Core messaging engine: dispatcher, middleware pipeline, resiliency mechanisms, in-memory transport, and DI extensions. |
| [`EricksonLopez.Messaging.Generators`](https://www.nuget.org/packages/EricksonLopez.Messaging.Generators) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Generators?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Generators) | Roslyn Incremental Generator for zero-reflection handler discovery and Native AOT `JsonSerializerContext` generation. |
| [`EricksonLopez.Messaging.Analyzers`](https://www.nuget.org/packages/EricksonLopez.Messaging.Analyzers) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Analyzers?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Analyzers) | Roslyn Diagnostic Analyzers enforcing architectural rules (`ELMSG002`, `ELMSG004`, `ELMSG005`, `ELMSG008`, `ELMSG010`). |
| [`EricksonLopez.Messaging.RabbitMQ`](https://www.nuget.org/packages/EricksonLopez.Messaging.RabbitMQ) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.RabbitMQ?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.RabbitMQ) | Production-grade RabbitMQ transport driver supporting AMQP 0-9-1, persistent delivery, and dead-lettering. |
| [`EricksonLopez.Messaging.AzureServiceBus`](https://www.nuget.org/packages/EricksonLopez.Messaging.AzureServiceBus) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.AzureServiceBus?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.AzureServiceBus) | Enterprise Azure Service Bus transport supporting Managed Identity (`DefaultAzureCredential`), batching, and deferral. |
| [`EricksonLopez.Messaging.AwsSqs`](https://www.nuget.org/packages/EricksonLopez.Messaging.AwsSqs) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.AwsSqs?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.AwsSqs) | AWS SQS transport supporting standard and FIFO queues, long polling, and delayed redelivery. |
| [`EricksonLopez.Messaging.Kafka`](https://www.nuget.org/packages/EricksonLopez.Messaging.Kafka) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Kafka?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Kafka) | High-throughput Apache Kafka transport supporting partition key routing, custom headers, and consumer groups. |
| [`EricksonLopez.Messaging.Events`](https://www.nuget.org/packages/EricksonLopez.Messaging.Events) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Events?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Events) | Transport bridge implementing `IEventPublisher` to relay domain and integration events across distributed brokers. |
| [`EricksonLopez.Messaging.Idempotency`](https://www.nuget.org/packages/EricksonLopez.Messaging.Idempotency) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Idempotency?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Idempotency) | Distributed message deduplication and lease lifecycle bridge backed by `EricksonLopez.Idempotency.Abstractions`. |
| [`EricksonLopez.Messaging.OpenTelemetry`](https://www.nuget.org/packages/EricksonLopez.Messaging.OpenTelemetry) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.OpenTelemetry?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.OpenTelemetry) | OpenTelemetry Semantic Conventions v1.26+ tracer and meter instrumentation. |
| [`EricksonLopez.Messaging.Testing`](https://www.nuget.org/packages/EricksonLopez.Messaging.Testing) | [![NuGet](https://img.shields.io/nuget/v/EricksonLopez.Messaging.Testing?style=flat-square)](https://www.nuget.org/packages/EricksonLopez.Messaging.Testing) | Testing harness with `InMemoryTestHarness`, `PublishedMessageList`, and `ConsumedMessageList`. |

---

## 📚 Documentation

> 🌐 **Official Portal & Documentation Hubs:** [EricksonLopez.Messaging Library Landing](https://ericksonlopez.dev/libraries/messaging/) · [Conceptual Docs](https://ericksonlopez.dev/docs/messaging/) · [API Reference](https://ericksonlopez.dev/api-reference/messaging/) · [GitHub Docs](https://github.com/ericksonlopezf/dotnet-messaging/tree/main/docs)

### 🎓 Step-by-Step Interactive Showcase (Levels 00 to 11)

The executable reference implementation is located in [`samples/EricksonLopez.Messaging.Showcase`](https://github.com/ericksonlopezf/dotnet-messaging/tree/main/samples/EricksonLopez.Messaging.Showcase). See the [Progressive Showcase Guide](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/showcase-guide.md) for full walkthroughs:

| Level | Topic | Description |
|---|---|---|
| [**Level 00**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-00-introduction.md) | **Conceptual & Invariant Foundation** | Problem statement, Native AOT philosophy, and functional `Result` control flow. |
| [**Level 01**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-01-event-bus-and-transports.md) | **Quick Start** | Minimal setup with `AddMessaging()`, typed handlers, and in-memory bus. |
| [**Level 02**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-02-middleware-and-telemetry.md) | **Full Configuration** | Resiliency builder, deduplication, consumer concurrency tuning, and health checks. |
| [**Level 03**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-03-zero-allocation-aot.md) | **Core Use Cases** | 1:N pub/sub, 1:1 point-to-point commands, batch publishing, and message envelopes. |
| [**Level 04**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-04-advanced-integration.md) | **Advanced Integration** | Roslyn compile-time generators, CloudEvents v1.0 events bridge, and `IKnownMessageTypeRegistry`. |
| [**Level 05**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-05-background-processing-and-lifecycle.md) | **Background Processing** | `MessagingConsumerHostedService`, in-flight message draining, and graceful shutdown. |
| [**Level 06**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-06-error-handling-and-resilience.md) | **Error Handling & Resiliency** | Exponential backoff with full jitter, circuit breakers, timeouts, and Dead Letter Queue (`IDeadLetterQueue`). |
| [**Level 07**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-07-scalability-and-performance.md) | **Scalability & Performance** | Concurrency tuning, readiness checks, batching, and zero-allocation `IBufferWriter<byte>`. |
| [**Level 08**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-08-customization.md) | **Customization** | Custom middlewares (`AuditMiddleware`), custom transports, and custom serializers. |
| [**Level 09**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-09-broker-extensions.md) | **Broker Extensions** | Dedicated transport configurations for RabbitMQ, Apache Kafka, Azure Service Bus, and AWS SQS. |
| [**Level 10**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-10-enterprise-patterns.md) | **Enterprise Patterns** | OpenTelemetry tracing and metrics, schema evolution with upcasting, partition routing, and test harnesses. |
| [**Level 11**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/level-11-internals.md) | **Comprehensive Public API Gate** | Deferral, distributed idempotency claim fencing, header sanitization, secret redaction, and `HandlerBinding`. |

### 📖 Technical Reference & Architecture Guides

- [**Quick Start Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/quickstart.md) — 5-minute fast track to defining contracts, implementing handlers, and publishing.
- [**Getting Started Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/getting-started.md) — Step-by-step tutorial on project setup, worker configuration, and broker integration.
- [**Architecture Blueprint**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/architecture.md) — Comprehensive architectural specifications, dispatch mechanics, and memory layout.
- [**Functional Map (Archetype III)**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/functional-map.md) — 5 formal invariant axes and stage-by-stage transition contracts.
- [**Public API Inventory**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/showcase/api-inventory.md) — Authoritative AST inventory across all 12 `src/` packages.
- [**API Reference (Microsoft Learn Style)**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/api-reference.md) — Complete 12-section contractual specification of public types, interfaces, delegates, contracts, and compiled examples.
- [**Architectural Decision Records (ADRs)**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-000-adr-index.md) — Navigable index of all 25 ADRs and permanent directorial rejection invariants.
- [**Technical Cookbook & Recipes**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/cookbook.md) — 14 production-ready integration recipes for cloud brokers, resiliency, CloudEvents, and idempotency.
- [**Best Practices Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/best-practices.md) — Production design patterns, immutability rules, and middleware ordering.
- [**Performance Overview**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/performance.md) — Native AOT dispatch, `ValueTask<Result>`, batching, and ThreadPool starvation prevention.
- [**Performance & Optimization Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/performance-guide.md) — Memory optimization, zero-copy buffers, and thread pool starvation prevention.
- [**Troubleshooting**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/troubleshooting.md) & [**FAQ**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/faq.md) — Diagnostic codes, circuit breaker state troubleshooting, and operational FAQ.
- [**Ecosystem Integration Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/ecosystem-integration.md) — Boundaries between `Messaging`, `Events`, `Mediator`, and `Outbox`.
- [**Build, CI/CD & Quality Engineering**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/ci-cd-and-quality.md) — Workflows, Coverlet coverage, SonarCloud, and Stryker.NET quality gates.
- [**NuGet Package Ecosystem**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/package-ecosystem.md) — CPM dependencies, package graph, and transport comparison matrix.
- [**Migration Guide (v3.0.0)**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/migration-v3.md) — Version 3.0.0 migration paths, upstream baseline upgrades, CloudEvents v1.0 integration, and driver configuration guidance.
- [**Abstractions Boundary Contract**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/boundary.md) — Authoritative boundary defining dependencies and forbidden references.
- [**Technical Debt Register**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/technical-debt.md) — Prioritized register of infrastructure and architectural tracking items.

---

## 📥 Installation

Install the core messaging engine and Roslyn tools via the .NET CLI:

### 1. Core Package & Roslyn Tooling (Required)

```bash
# Core messaging engine
dotnet add package EricksonLopez.Messaging

# Roslyn Incremental Generator for Native AOT zero-reflection registration
dotnet add package EricksonLopez.Messaging.Generators

# Roslyn Diagnostic Analyzers enforcing architectural rules
dotnet add package EricksonLopez.Messaging.Analyzers
```

### 2. Broker Transport Drivers (Choose as needed)

```bash
# RabbitMQ (AMQP 0-9-1)
dotnet add package EricksonLopez.Messaging.RabbitMQ

# Azure Service Bus (Managed Identity / Connection Strings)
dotnet add package EricksonLopez.Messaging.AzureServiceBus

# AWS SQS (Standard & FIFO Queues)
dotnet add package EricksonLopez.Messaging.AwsSqs

# Apache Kafka (High-Throughput Partition Routing)
dotnet add package EricksonLopez.Messaging.Kafka
```

### 3. Observability, Integrations & Testing

```bash
# OpenTelemetry Semantic Tracing & Metrics
dotnet add package EricksonLopez.Messaging.OpenTelemetry

# Domain Events to Distributed Messaging Bridge
dotnet add package EricksonLopez.Messaging.Events

# Distributed Message Deduplication & Idempotency Lease Bridge
dotnet add package EricksonLopez.Messaging.Idempotency

# In-Memory Testing Harness & Assertions
dotnet add package EricksonLopez.Messaging.Testing
```

---

## 🚀 Quick Start

### Step 1: Define Immutable Message Contracts

Message contracts are immutable records implementing `IMessage` and decorated with `[MessageType("...")]`:

```csharp
using System;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;

namespace Shop.Contracts;

// Define an immutable message contract with an explicit type discriminator
[MessageType("orders.order-created.v1")]
public sealed record OrderCreatedMessage(
    Guid OrderId,
    string CustomerNumber,
    decimal TotalAmount,
    DateTimeOffset CreatedAtUtc) : IMessage;
```

### Step 2: Implement Scoped Message Handler

Handlers implement `IMessageHandler<T>` and return `ValueTask<Result>` for functional error propagation:

```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using Microsoft.Extensions.Logging;

namespace Shop.Handlers;

public sealed class OrderCreatedHandler : IMessageHandler<OrderCreatedMessage>
{
    private readonly ILogger<OrderCreatedHandler> _logger;

    public OrderCreatedHandler(ILogger<OrderCreatedHandler> logger)
    {
        _logger = logger;
    }

    public async ValueTask<Result> HandleAsync(
        OrderCreatedMessage message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        if (message.TotalAmount <= 0)
        {
            // Business validation failure: rejected without throwing costly exceptions
            return Result.Failure(Error.Validation(
                code: "Order.InvalidAmount",
                description: "Order total amount must be strictly greater than zero."));
        }

        _logger.LogInformation(
            "Processing Order {OrderId} for Customer {Customer} (MessageId: {MessageId})",
            message.OrderId,
            message.CustomerNumber,
            context.Metadata.MessageId);

        // Execute downstream business operations...
        await Task.Yield();

        return Result.Success();
    }
}
```

### Step 3: Register Messaging & Resiliency Middleware

Configure the messaging pipeline in `Program.cs` using the fluent API:

```csharp
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using EricksonLopez.Messaging;
using Shop.Contracts;
using Shop.Handlers;

var builder = Host.CreateApplicationBuilder(args);

// Register messaging with resiliency middleware
builder.Services.AddMessaging(options =>
{
    // 1. Capture unhandled exceptions into Result failures
    options.AddExceptionHandling();

    // 2. Structured logging & distributed tracing
    options.AddLogging();
    options.AddTracing();

    // 3. Fast-failing circuit breaker for outage protection
    options.AddCircuitBreaker(cb =>
    {
        cb.FailureThreshold = 5;
        cb.BreakDuration = TimeSpan.FromSeconds(30);
    });

    // 4. Exponential backoff retry with full-jitter randomization
    options.AddRetry(retry =>
    {
        retry.MaxRetries = 3;
        retry.InitialDelay = TimeSpan.FromMilliseconds(200);
    });

    // 5. Handler execution deadline enforcement
    options.AddHandlerTimeout(TimeSpan.FromSeconds(15));
});

// Automatically register compile-time discovered handlers & JSON context (Zero Reflection)
builder.Services.AddGeneratedMessagingHandlers();

// Or register handlers manually
// builder.Services.AddMessageHandler<OrderCreatedMessage, OrderCreatedHandler>();

var app = builder.Build();
await app.RunAsync();
```

### Step 4: Publish Messages via `IMessagePublisher`

Inject `IMessagePublisher` to publish messages across the active transport:

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using Shop.Contracts;

public sealed class OrderService
{
    private readonly IMessagePublisher _publisher;

    public OrderService(IMessagePublisher publisher)
    {
        _publisher = publisher;
    }

    public async Task<Result> PlaceOrderAsync(
        Guid orderId,
        string customerNumber,
        decimal totalAmount,
        CancellationToken cancellationToken = default)
    {
        var message = new OrderCreatedMessage(
            OrderId: orderId,
            CustomerNumber: customerNumber,
            TotalAmount: totalAmount,
            CreatedAtUtc: DateTimeOffset.UtcNow);

        // Publish to the configured message transport
        var result = await _publisher.PublishAsync(message, cancellationToken: cancellationToken);

        if (result.IsFailure)
        {
            // Handle error explicitly without catching exceptions
            return Result.Failure(result.Error);
        }

        return Result.Success();
    }
}
```

---

## 💡 Core Use Cases

### Use Case 1: Clean Architecture Message Consumer with Functional Result

Implement Clean Architecture message handlers where non-retryable business validation failures return `Result.Failure(Error.Validation(...))` to acknowledge messages and prevent poison retry loops, while transient faults trigger resiliency policies.

```csharp
using System;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;

public sealed class ProcessPaymentHandler : IMessageHandler<ProcessPaymentCommand>
{
    public async ValueTask<Result> HandleAsync(
        ProcessPaymentCommand message,
        MessageContext context,
        CancellationToken cancellationToken = default)
    {
        if (message.Amount <= 0)
        {
            // Explicit business failure: logged and acknowledged to avoid poison-message storms
            return Result.Failure(Error.Validation("Payment.InvalidAmount", "Payment amount must be positive."));
        }

        return Result.Success();
    }
}

[MessageType("payments.process-payment.v1")]
public sealed record ProcessPaymentCommand(Guid PaymentId, decimal Amount) : IMessage;
```

### Use Case 2: Multi-Step Resiliency Pipeline with Circuit Breaker & Retry

Protect mission-critical services against cascading network failures using full-jitter exponential backoffs and circuit breakers.

```csharp
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using EricksonLopez.Messaging;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMessaging(options =>
{
    options.AddExceptionHandling();
    options.AddLogging();
    options.AddTracing();

    // Fast-fail after 5 failures; probe after 30s
    options.AddCircuitBreaker(cb =>
    {
        cb.FailureThreshold = 5;
        cb.BreakDuration = TimeSpan.FromSeconds(30);
        // SamplingDuration: observation window. Failures older than this window don't count toward
        // FailureThreshold — the consecutive failure counter resets when the window expires.
        cb.SamplingDuration = TimeSpan.FromSeconds(60);
    });

    // Retry 3 times with randomized exponential delays
    options.AddRetry(retry =>
    {
        retry.MaxRetries = 3;
        retry.InitialDelay = TimeSpan.FromMilliseconds(250);
    });

    options.AddHandlerTimeout(TimeSpan.FromSeconds(10));
});
```

### Use Case 3: High-Throughput Batch Publishing

Publish hundreds of messages per network frame utilizing `IBatchMessageTransport` on supported drivers (Azure Service Bus, InMemory) or transparent sequential fallback on others to streamline multi-message delivery.

```csharp
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;

public sealed class InvoiceBatchDispatcher
{
    private readonly IMessagePublisher _publisher;

    public InvoiceBatchDispatcher(IMessagePublisher publisher) => _publisher = publisher;

    public async Task<Result> DispatchInvoicesAsync(
        IEnumerable<InvoiceGeneratedMessage> invoices,
        CancellationToken cancellationToken = default)
    {
        var options = new MessagePublishOptions
        {
            Destination = "invoices.generated.topic"
        };

        // Utilizes native transport batching behind the scenes
        return await _publisher.PublishBatchAsync(invoices, options, cancellationToken);
    }
}

[MessageType("invoicing.invoice-generated.v1")]
public sealed record InvoiceGeneratedMessage(Guid InvoiceId, decimal Amount) : IMessage;
```

### Use Case 4: Schema Evolution via Transparent Message Upcasting

Evolve message contracts from V1 to V2 without breaking existing consumers or requiring lockstep service redeployments.

```csharp
using System;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Attributes;
using EricksonLopez.Messaging.Contracts;

var builder = Host.CreateApplicationBuilder(args);

// 1. Configure upcasting in DI
builder.Services.AddMessaging(options => options.AddUpcasting());
builder.Services.AddMessageUpcaster<OrderPlacedV1, OrderPlacedV2, OrderPlacedV1ToV2Upcaster>();
builder.Services.AddMessageHandler<OrderPlacedV2, OrderPlacedV2Handler>();

// 2. Define message versions
[MessageType("orders.placed.v1")]
public sealed record OrderPlacedV1(Guid OrderId, decimal Amount) : IMessage;

[MessageType("orders.placed.v2")]
public sealed record OrderPlacedV2(Guid OrderId, decimal Amount, string Currency) : IMessage;

// 3. Implement strongly typed upcaster
public sealed class OrderPlacedV1ToV2Upcaster : IMessageUpcaster<OrderPlacedV1, OrderPlacedV2>
{
    public OrderPlacedV2 Upcast(OrderPlacedV1 oldMessage, TransportMessageMetadata metadata)
        => new(oldMessage.OrderId, oldMessage.Amount, "USD");
}
```

### Use Case 5: Domain Events to Distributed Message Bridge

Translate domain events raised inside aggregate roots to distributed message brokers automatically via `EricksonLopez.Messaging.Events`.

```csharp
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Events;

var builder = Host.CreateApplicationBuilder(args);

builder.Services.AddMessaging();
builder.Services.AddMessagingEventPublisher(options =>
{
    options.ThrowOnFailure = false;
    options.DestinationResolver = eventType => $"{eventType.Name.ToLowerInvariant()}.events.v1";
});
```

### Use Case 6: Custom Context & Tenant Validation Middleware

Enforce multi-tenant isolation and security header policies before message handlers are invoked.

```csharp
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Result;

public sealed class TenantSecurityMiddleware : IMessageMiddleware
{
    public async ValueTask<Result> InvokeAsync(
        MessageContext context,
        MessageExecutionDelegate next,
        CancellationToken cancellationToken = default)
    {
        if (context.Metadata.Headers is null ||
            !context.Metadata.Headers.TryGetValue("X-Tenant-Id", out var tenantId) ||
            string.IsNullOrWhiteSpace(tenantId))
        {
            return Result.Failure(Error.Validation("Security.MissingTenant", "Message lacks required X-Tenant-Id header."));
        }

        context.Items["TenantId"] = tenantId;
        return await next(context, cancellationToken);
    }
}
```

---

## 🔌 Configuration & Integrations

### Transport Drivers

#### 1. In-Memory Channel Transport (`System.Threading.Channels`)
```csharp
// Enabled by default with AddMessaging(), or tuned with custom channel capacity
builder.Services.AddMessaging();
```

#### 2. Azure Service Bus (`EricksonLopez.Messaging.AzureServiceBus`)
```csharp
using Azure.Identity;
using EricksonLopez.Messaging.AzureServiceBus;

builder.Services.AddAzureServiceBusMessagingTransport(options =>
{
    // Managed Identity (Recommended for Cloud Native / Zero Secrets)
    options.FullyQualifiedNamespace = "myservicebus.servicebus.windows.net";
    options.Credential = new DefaultAzureCredential();

    // Or Connection String Authentication:
    // options.ConnectionString = "Endpoint=sb://...";
});
```

#### 3. RabbitMQ (`EricksonLopez.Messaging.RabbitMQ`)
```csharp
using EricksonLopez.Messaging.RabbitMQ;

builder.Services.AddRabbitMqMessagingTransport(options =>
{
    options.HostName     = "rabbitmq.internal.local";
    options.Port         = 5672;
    options.VirtualHost  = "/production";
    options.UserName     = "app_user";
    options.Password     = "secure_password";
    options.ExchangeName = "app.direct";
});
```

#### 4. AWS SQS (`EricksonLopez.Messaging.AwsSqs`)
```csharp
using EricksonLopez.Messaging.AwsSqs;

builder.Services.AddAwsSqsMessagingTransport(options =>
{
    options.Region              = "us-east-1";
    options.WaitTimeSeconds     = 20; // Long polling to minimize API charges
    options.MaxNumberOfMessages = 10;
});
```

#### 5. Apache Kafka (`EricksonLopez.Messaging.Kafka`)
```csharp
using EricksonLopez.Messaging.Kafka;

builder.Services.AddKafkaMessagingTransport(options =>
{
    options.BootstrapServers = "kafka-1:9092,kafka-2:9092";
    options.GroupId          = "orders-consumer-group";
    options.ClientId         = "orders-service";
    options.EnableAutoCommit = false; // Offsets committed after handler Ack
});
```

---

### OpenTelemetry Tracing & Metrics

Instrument the distributed messaging pipeline with OpenTelemetry Semantic Conventions v1.26+:

```csharp
using OpenTelemetry.Trace;
using OpenTelemetry.Metrics;

builder.Services.AddOpenTelemetry()
    .WithTracing(tracing =>
    {
        tracing.AddMessagingInstrumentation();
        tracing.AddOtlpExporter();
    })
    .WithMetrics(metrics =>
    {
        metrics.AddMessagingInstrumentation();
        metrics.AddOtlpExporter();
    });
```

---

### Domain Events Integration Bridge

Bridge domain events from `EricksonLopez.Events` directly to distributed message brokers:

```csharp
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Events;

builder.Services.AddMessaging();
builder.Services.AddMessagingEventPublisher(options =>
{
    options.ThrowOnFailure = false;
    options.DestinationResolver = type => $"{type.Name.ToLowerInvariant()}.events.v1";
});
```

---

### Roslyn Diagnostic Analyzers

`EricksonLopez.Messaging.Analyzers` automatically validates architectural constraints at build time:

| Diagnostic ID | Severity | Category | Title & Description | CodeFix |
| :--- | :---: | :---: | :--- | :---: |
| **`ELMSG002`** | `Error` | Architecture | **Message Type Must Declare `[MessageType]` Attribute**<br/>Ensures all `IMessage` contracts declare unique identifiers for Native AOT routing. | No |
| **`ELMSG004`** | `Error` | Architecture | **`IMessageHandler` Must Be Registered As Scoped**<br/>Prevents singleton/transient handler leaks and ensures isolated `IServiceScope` per message. | No |
| **`ELMSG005`** | `Error` | Architecture | **Message Contract Must Not Reference Domain Entities**<br/>Prevents domain models and entity references from leaking into distributed contracts. | No |
| **`ELMSG008`** | `Error` | Performance | **Message Handler Must Not Block Synchronously**<br/>Detects `.Result`, `.Wait()`, or `.GetAwaiter().GetResult()` to eliminate thread pool starvation. | No |
| **`ELMSG010`** | `Error` | Usage | **Handler Must Return `ValueTask<Result>`**<br/>Enforces explicit functional error handling and zero-allocation execution paths. | No |

---

## 🧪 Testing & Quality

### In-Memory Testing Harness (`EricksonLopez.Messaging.Testing`)

Validate published and consumed messages in unit or integration tests without spinning up Docker containers:

```csharp
using System.Text;
using System.Threading.Tasks;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Testing;
using Xunit;

public sealed class OrderPublishingTests
{
    [Fact]
    public async Task PublishRawAsync_ValidMessage_TracksInPublishedMessageList()
    {
        // Arrange
        var harness = new InMemoryTestHarness();
        var metadata = TransportMessageMetadata.Create("orders.order-created.v1");
        var payload = Encoding.UTF8.GetBytes("{\"OrderId\":\"a6f1d2...\"}");

        // Act
        var result = await harness.PublishRawAsync(
            destination: "orders.order-created.v1",
            payload: payload,
            metadata: metadata);

        // Assert
        Assert.True(result.IsSuccess);
        Assert.Single(harness.PublishedMessages);
        Assert.Equal("orders.order-created.v1", harness.PublishedMessages[0].Metadata.MessageType);
    }
}
```

### Roy Osherove Test Naming Standard ([ADR-015](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-015-test-naming-osherove-ide1006.md))

All test suites follow the strict convention:
`[UnitOfWork]_[StateUnderTest]_[ExpectedBehavior]`

- `PublishAsync_PlainMessageWithoutAttribute_UsesTypeNameAndCustomDestination`
- `ConsumeAsync_WithCircuitBreakerOpen_FastFailsWithoutCallingHandler`
- `DispatchAsync_ValidPayload_ResolvesScopedHandlerAndReturnsSuccess`

### Quality Gates & Mutation Testing

- **100% Target Automated Code Coverage**: Verified across 11 test projects.
- **Stryker.NET Mutation Score $\ge 95\%$**: Matrix evaluation across all 12 packages.
- **Compiler Warnings as Errors**: `<TreatWarningsAsErrors>true</TreatWarningsAsErrors>` enforced across all builds.
- **Native AOT Smoke Testing**: Dedicated `tests/EricksonLopez.Messaging.AotSmokeTest` verified under full `<PublishAot>true</PublishAot>`.

---

## ⚡ Performance Benchmarks

> **Environment:** .NET 10.0.14, X64 RyuJIT x86-64-v3, 12th Gen Intel Core i7-12700K, BenchmarkDotNet v0.15.8

### Primary Operations Benchmark

| Benchmark Operation | Mean Latency | Allocated Memory | Note |
| :--- | ---: | ---: | :--- |
| `ZeroAlloc_MessageTypeCache_ResolveTypeName` | `0.76 ns` | **0 B** | Cached static generic metadata resolution |
| `Handler_ResolveTypeName` | `0.97 ns` | **0 B** | Fast handler type name resolution |
| `ZeroAlloc_MiddlewarePipeline_InvokeChain` | `7.37 ns` | **0 B** | Pre-compiled inline delegate chain with `ValueTask<Result>` |
| `Serialization_SerializeBufferWriter` | `89.95 ns` | **136 B** | Zero-copy `IBufferWriter<byte>` serialization |
| `Serialization_Serialize` | `112.18 ns` | **96 B** | `JsonSerializerContext` compile-time UTF-8 serialization |
| `Deserialization_Deserialize` | `426.31 ns` | **168 B** | Direct `ReadOnlyMemory<byte>` source-generated deserialization |
| `Send_Message` | `450.58 ns` | **336 B** | Direct point-to-point send through in-memory channel |
| `Publish_Message` | `456.63 ns` | **336 B** | UUIDv7 metadata + UTF-8 JSON + channel handoff |
| `Dispatch_Simple` | `635.67 ns` | **560 B** | End-to-end JSON deserialize + `MessageContext` + scoped handler |
| `Dispatch_PooledContext` | `664.76 ns` | **504 B** | `ObjectPool<MessageContext>` reuse (-56 B) |
| `Dispatch_WithDefaultPipeline` | `791.11 ns` | **504 B** | `ObjectPool<MessageContext>` (-56 B) + `Tracing`/`Logging`/`ExceptionHandling` (+0 B) |
| `Dispatch_CancelledPath` | `6,115.98 ns` | **1,184 B** | Cancelled execution path allocation bound |

*(All empirical figures are continuously enforced against `benchmarks/results/baseline.json` via `scripts/verify-benchmark-gate.ps1`).*

---

## 🌐 Compatibility & Technical Matrix

### Target Frameworks & Native AOT Support

| Package | .NET 10.0 | .NET Standard 2.0 | `IsAotCompatible` | `EnableTrimAnalyzer` | Status |
| :--- | :---: | :---: | :---: | :---: | :--- |
| `EricksonLopez.Messaging.Abstractions` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.Generators` | :x: | :white_check_mark: | N/A | N/A | Roslyn Compiler Tool |
| `EricksonLopez.Messaging.Analyzers` | :x: | :white_check_mark: | N/A | N/A | Roslyn Compiler Tool |
| `EricksonLopez.Messaging.RabbitMQ` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.AzureServiceBus` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.AwsSqs` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.Kafka` | :white_check_mark: | :x: | :x: | :white_check_mark: | Caveat (librdkafka C++ native interop; `IsAotCompatible=false`) |
| `EricksonLopez.Messaging.Events` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.Idempotency` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.OpenTelemetry` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |
| `EricksonLopez.Messaging.Testing` | :white_check_mark: | :x: | :white_check_mark: | :white_check_mark: | Native AOT Verified |

---

### Transport Capability Comparison Matrix

| Feature / Capability | In-Memory | RabbitMQ | Azure Service Bus | AWS SQS | Apache Kafka |
| :--- | :---: | :---: | :---: | :---: | :---: |
| **Publish (`PublishRawAsync`)** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| **Subscribe (`SubscribeAsync`)** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| **Batch Publishing (`IBatchMessageTransport`)** | :white_check_mark: | Sequential Fallback | :white_check_mark: (`ServiceBusMessageBatch`) | :white_check_mark: (`SendMessageBatch`) | Sequential Fallback |
| **Scheduled Deferral (`IDeferableMessageTransport`)** | :white_check_mark: (`TimeProvider`) | :x: | :white_check_mark: (`ScheduledEnqueueTime`) | :x: | :x: |
| **Partition Key Routing (`[PartitionKey]`)** | :white_check_mark: (Partitioned Channels) | `partition-key` Header | `PartitionKey` (+ `SessionId` opt-in) | `MessageGroupId` (`.fifo`) / Header | Record `Message.Key` |
| **Passwordless Auth (Managed Identity / IAM)** | N/A | TLS / AMQPS | :white_check_mark: (`TokenCredential`) | IAM Roles | SASL / TLS |
| **Dead-Letter Routing** | Via `IDeadLetterQueue` | `BasicNack(requeue: false)` (`x-dead-letter-exchange`) | Native `$DeadLetterQueue` + `IDeadLetterQueue` | Queue Redrive Policy + `IDeadLetterQueue` | Via `IDeadLetterQueue` + Offset Commit |
| **Readiness Probe (`ITransportReadinessCheck`)** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: |
| **Native AOT Compatible** | :white_check_mark: | :white_check_mark: | :white_check_mark: | :white_check_mark: | :x: (`librdkafka` Caveat) |

---

> 🛡️ **Target Framework & Lifecycle Policy**: All production runtime packages target `.NET 10 LTS` (`net10.0`) exclusively to unlock RyuJIT AVX-512 hardware vectorization, Native AOT code generation, and zero-allocation primitives without conditional multi-targeting overhead ([ADR-025](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-025-monotargeting-dotnet-10.md)). Roslyn compiler tooling (`Generators` and `Analyzers`) targets `.NET Standard 2.0` (`netstandard2.0`) for universal IDE and SDK host compatibility.

## 🏛️ Architecture & Design Principles

### Distributed Systems Invariants & Guarantees

| Dimension | Contract & Boundary (`EricksonLopez.Messaging`) |
|---|---|
| **(a) Preconditions** | Non-null `IMessage` decorated with `[MessageType("...")]` (`ELMSG002`), non-whitespace destination, every serialized contract registered in a `JsonSerializerContext` (zero reflection fallback), handlers registered as `Scoped` (`ELMSG004`), and reserved envelope headers (`message-id`, `tenant-id`, `traceparent`, etc.) protected by `ReservedMessageHeaders`. |
| **(b) Consistency Boundary** | Out-of-process broker transport provides **`at-least-once`** delivery; `EricksonLopez.Messaging` does **not** open database transactions or store outbox rows (`ADR-004`, `ADR-011` — pair with `EricksonLopez.Outbox` for DB atomicity). Consumer deduplication is **effectively-once** per `(MessageId, TenantId, handlerScope)` when backed by `EricksonLopez.Messaging.Idempotency` (`OwnerToken` + `ConcurrencyVersion` claim fencing). |
| **(c) Failure Model** | API boundary violations throw standard guard exceptions (`ArgumentNullException`, `ArgumentException`); operational dispatch and handler outcomes return `ValueTask<Result>` mapped deterministically to `TransportAckResult`: `Ack` on `Result.Success()`, `NackRequeue` on transient/cancelled/open-circuit/`InFlightConflict`, and `IDeadLetterQueue` / `DeadLetter` on fatal/validation rejections (`SecretRedactor` applied). |
| **(d) Temporal & Lease Semantics** | `RetryMiddleware` applies exponential backoff with full jitter via `TimeProvider`; `CircuitBreakerOptions.SamplingDuration` and `BreakDuration` govern circuit transitions; `HandlerTimeoutOptions.Timeout` enforces linked cancellation deadlines; `IDeferableMessageTransport.DeferRawAsync` schedules delayed redelivery; `MessagingIdempotencyOptions.RetentionBuffer` extends durable deduplication retention beyond lease expiration. |
| **(e) Safety vs. Liveness** | **Safety**: `System.Threading.Lock`, monotonic Kafka offset watermarks (`PartitionOffsetTracker`), bounded `InMemoryMessageDeduplicationStore` LRU eviction, and `OwnerToken` claim fencing protect correctness under concurrency. **Liveness**: `BoundedChannelFullMode.Wait` backpressure, per-message `IServiceScope`, and graceful `DrainInFlightMessagesAsync` prevent thread/memory exhaustion and message loss on shutdown. |

### Message Dispatch & Consumption Lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant Broker as "Message Broker / Transport"
    participant Consumer as IMessageConsumer
    participant Serializer as NativeAotJsonSerializer
    participant Pipeline as Middleware Pipeline
    participant Upcaster as MessageUpcastingMiddleware
    participant CB as CircuitBreakerMiddleware
    participant Retry as RetryMiddleware
    participant Timeout as HandlerTimeoutMiddleware
    participant Dispatcher as DefaultMessageDispatcher
    participant Scope as IServiceScope
    participant Handler as "IMessageHandler<T>"

    Broker->>Consumer: "SubscribeAsync callback (payload, metadata)"
    Consumer->>Serializer: "Deserialize(payload, targetType)"
    Serializer-->>Consumer: "MessageEnvelope<T>"
    Consumer->>Pipeline: "InvokeAsync(context)"
    Pipeline->>Upcaster: "Check & Upcast Schema"
    Upcaster->>CB: "Evaluate Circuit State (Closed?)"
    CB->>Retry: "Execute with Backoff Policy"
    Retry->>Timeout: "Execute with Linked CancellationToken"
    Timeout->>Dispatcher: "DispatchAsync(message, context)"
    Dispatcher->>Scope: "CreateScope() & Resolve Handler"
    Scope->>Handler: "HandleAsync(message, context, token)"
    Handler-->>Dispatcher: "ValueTask<Result>"
    Dispatcher-->>Consumer: "Result.Success() / Result.Failure()"
    Consumer->>Broker: "TransportAckResult (Ack / NackRequeue / DeadLetter)"
```

---

### Circuit Breaker State Machine ([ADR-018](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/docs/adr/adr-018-circuit-breaker-middleware.md))

```mermaid
stateDiagram-v2
    [*] --> Closed
    
    Closed --> Open: "Failure threshold exceeded (e.g. 5 failures)"
    Closed --> Closed: "Success or failure below threshold"
    
    Open --> HalfOpen: "Break duration elapsed (e.g. 30s)"
    Open --> Open: "Fast-fail incoming messages with Result.Failure"
    
    HalfOpen --> Closed: "Probe message execution succeeds"
    HalfOpen --> Open: "Probe message execution fails"
```

---

## 🛡️ Best Practices & Anti-Patterns

| Scenario | ❌ Anti-Pattern / Avoid | ✅ Recommended Practice |
| :--- | :--- | :--- |
| **Control Flow** | Throwing business exceptions inside message handlers. | Returning strongly typed `Result.Failure(Error.Validation(...))` to acknowledge non-retryable errors. |
| **Handler Lifetime** | Registering `IMessageHandler<T>` as `Singleton` or `Transient` (`ELMSG004`). | Registering handlers strictly with `Scoped` lifetime (`AddMessageHandler`). |
| **Message Contracts** | Referencing domain entity models or aggregate roots in contracts (`ELMSG005`). | Defining immutable `sealed record` types with primitive properties and `[MessageType]`. |
| **Async Operations** | Synchronously blocking with `.Result` or `.Wait()` (`ELMSG008`). | Using non-blocking `await` and forwarding the supplied `CancellationToken`. |
| **High-Throughput Publishing** | Looping `PublishAsync` calls in high-volume batch scenarios. | Utilizing `PublishBatchAsync` to leverage `IBatchMessageTransport` network frame packing. |
| **Broker Transport Leaks** | Referencing broker-specific SDK types inside domain handlers. | Encapsulating broker drivers behind `IMessageTransport` and configuring options in DI. |
| **Schema Evolution** | Breaking message schemas when adding or removing payload fields. | Implementing `IMessageUpcaster<TOld, TNew>` to migrate legacy schemas transparently. |

---

## ⚠️ Troubleshooting & Common Pitfalls

> [!CAUTION]
> Avoid synchronous blocking (`.Result`, `.Wait()`, `.GetAwaiter().GetResult()`) inside any message handler. Synchronous blocking inside asynchronous consumers starves the .NET ThreadPool and can cause catastrophic system freezes under high message ingestion rates. Enforced by Roslyn rule **`ELMSG008`**.

### 1. Diagnostic Codes & Resolutions

- **`Messaging.HandlerNotFound`**:
  - **Symptom:** Incoming messages fail with `Messaging.HandlerNotFound`.
  - **Cause:** No handler registered for the incoming `[MessageType]` string identifier.
  - **Resolution:** Invoke `services.AddMessageHandler<TMessage, THandler>()` or `services.AddGeneratedMessagingHandlers()` in `Program.cs`. Ensure the `[MessageType("...")]` string matches between publisher and subscriber.
- **`Messaging.CircuitBreaker.Open`**:
  - **Symptom:** Inbound messages immediately short-circuit with `Messaging.CircuitBreaker.Open` (`TransportAckResult.NackRequeue` for deferred redelivery, not Dead-Letter Queue) without reaching handler logic.
  - **Cause:** Downstream failures exceeded `FailureThreshold` in `CircuitBreakerOptions`.
  - **Resolution:** Inspect logs for downstream service or database outages. The circuit breaker automatically transitions to `HalfOpen` after `BreakDuration` (default: 30s) and self-heals upon the first successful execution.
- **`Messaging.Handler.Timeout`**:
  - **Symptom:** Handler executions terminate with `Messaging.Handler.Timeout`.
  - **Cause:** Processing exceeded the configured execution deadline.
  - **Resolution:** Adjust the timeout via `options.AddHandlerTimeout(TimeSpan.FromSeconds(30))` and ensure all inner async calls propagate `context.CancellationToken`.
- **`Messaging.DeserializationFailed`**:
  - **Symptom:** Deserializer fails to reconstruct payload under Native AOT.
  - **Cause:** Missing `[JsonSerializable(typeof(T))]` or `EricksonLopez.Messaging.Generators` not referenced.
  - **Resolution:** Reference `EricksonLopez.Messaging.Generators` so that `GeneratedMessagingJsonSerializerContext` automatically registers all `IMessage` contracts at compile time.

---

## 🌐 Part of the EricksonLopez Ecosystem

`EricksonLopez.Messaging` is a foundational component of the **EricksonLopez** .NET ecosystem:

- 🧱 [**EricksonLopez.SharedKernel**](https://github.com/ericksonlopezf/dotnet-shared-kernel) — Domain Primitives, Specifications, and Domain Events.
- ⚡ [**EricksonLopez.Result**](https://github.com/ericksonlopezf/dotnet-result) — High-Performance Struct-Based Result Pattern & Telemetry.
- 📢 [**EricksonLopez.Events**](https://github.com/ericksonlopezf/dotnet-events) — In-process domain event dispatching and notification pipelines.
- 🔄 [**EricksonLopez.Mediator**](https://github.com/ericksonlopezf/dotnet-mediator) — Zero-allocation, compile-time CQRS mediator for in-process commands and queries.
- 📬 [**EricksonLopez.Outbox**](https://github.com/ericksonlopezf/dotnet-outbox) — Guaranteed at-least-once transactional outbox and inbox relay.
- 🔍 [**EricksonLopez.Specification**](https://github.com/ericksonlopezf/dotnet-specification) — Composable, AOT-first Specification Pattern for query composition.
- 🏢 [**EricksonLopez.MultiTenancy**](https://github.com/ericksonlopezf/dotnet-multitenancy) — Multi-tenant resolution, tenant isolation, and PostgreSQL RLS security.

---

## 🤝 Contributing

We welcome contributions! Please review our community guidelines:

### Development Workflow

1. **Prerequisites**: .NET 10.0 SDK.
2. **Build Solution**:
   ```bash
   dotnet build EricksonLopez.Messaging.slnx --configuration Release
   ```
3. **Execute Test Suite**:
   ```bash
   dotnet test EricksonLopez.Messaging.slnx --configuration Release
   ```
4. **Run Mutation Testing**:
   ```bash
   dotnet stryker --config-file stryker-config.json
   ```

### Community Health Resources

- 📖 [**Contributing Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/CONTRIBUTING.md) — Prerequisites, PR workflow, coding standards, and testing policies.
- 📜 [**Code of Conduct**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/CODE_OF_CONDUCT.md) — Contributor Covenant v2.1 standards.
- 🔒 [**Security Policy**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/SECURITY.md) — Vulnerability disclosure process and Sigstore supply chain attestation.
- 💬 [**Support Guide**](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/SUPPORT.md) — Support channels, issue triage, and community resources.

---

## 📄 License

Distributed under the [MIT License](https://github.com/ericksonlopezf/dotnet-messaging/blob/main/LICENSE).

Copyright © 2026 Erickson Lopez.
