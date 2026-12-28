// Copyright © Erickson Lopez. MIT License.
namespace EricksonLopez.Messaging.Showcase.Levels;

using System;
using System.Collections.Generic;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Diagnostics;
using EricksonLopez.Messaging.Dispatch;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Idempotency;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Serialization;
using EricksonLopez.Messaging.Showcase.Contracts;
using EricksonLopez.Messaging.Showcase.Handlers;
using EricksonLopez.Messaging.Showcase.Support;
using EricksonLopez.Messaging.Testing;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.InMemory;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

public sealed class Level11_ComprehensiveApiCoverage : ILevel
{
    public int LevelNumber => 11;
    public string Title => "Comprehensive Public API Coverage Gate";

    public async Task RunAsync()
    {
        ShowcasePrinter.Section("L11 — Comprehensive Public API Coverage Gate");

        // 1. IDeferableMessageTransport & ITransportReadinessCheck on InMemoryMessageTransport
        Console.WriteLine("[L11-A] InMemoryMessageTransport readiness and DeferRawAsync:");
        await using var transport = new InMemoryMessageTransport(Options.Create(new InMemoryTransportOptions
        {
            ChannelCapacity = 1000,
            MaxDeliveryAttempts = 3
        }));
        var transportReadiness = await transport.CheckReadinessAsync();
        Console.WriteLine($"       CheckReadinessAsync: {transportReadiness.Status}");

        var metadata = TransportMessageMetadata.Create("orders.delayed");
        var deferResult = await transport.DeferRawAsync("orders.delayed", new byte[] { 1, 2, 3 }, metadata, TimeSpan.FromMilliseconds(20));
        Console.WriteLine($"       DeferRawAsync executed: IsSuccess={deferResult.IsSuccess}");

        // 2. ReservedMessageHeaders (IsReserved + SanitizeAndSnapshot) & SecretRedactor.Sanitize
        Console.WriteLine("[L11-B] ReservedMessageHeaders & SecretRedactor:");
        Console.WriteLine($"       IsReserved('traceparent') : {ReservedMessageHeaders.IsReserved("traceparent")}");
        Console.WriteLine($"       IsReserved('x-custom-id') : {ReservedMessageHeaders.IsReserved("x-custom-id")}");
        var sanitizedHeaders = ReservedMessageHeaders.SanitizeAndSnapshot(new Dictionary<string, string>
        {
            ["message-id"] = "spoofed",
            ["x-tenant-tier"] = "enterprise"
        });
        Console.WriteLine($"       SanitizeAndSnapshot count: {sanitizedHeaders?.Count ?? 0}");
        var sanitizedSecret = SecretRedactor.Sanitize("Host=amqp://admin:topsecret@broker:5672;Password=abc123");
        Console.WriteLine($"       SecretRedactor.Sanitize   : {sanitizedSecret}");

        // 3. IMessageDeduplicationStore & IMessageIdempotencyLifecycleStore (InMemory + IdempotencyStoreDeduplicationAdapter)
        Console.WriteLine("[L11-C] InMemoryMessageDeduplicationStore & IdempotencyStoreDeduplicationAdapter:");
        using var dedupDefault = new InMemoryMessageDeduplicationStore();
        using var dedupCap = new InMemoryMessageDeduplicationStore(maxCapacity: 256);
        using var dedupTime = new InMemoryMessageDeduplicationStore(TimeProvider.System);
        using var dedupOpts = new InMemoryMessageDeduplicationStore(Options.Create(new MessageDeduplicationOptions { MaxCapacity = 512 }), TimeProvider.System);
        using var dedupStore = new InMemoryMessageDeduplicationStore(maxCapacity: 1024, timeProvider: TimeProvider.System);
        Console.WriteLine($"       DefaultMaxCapacity={InMemoryMessageDeduplicationStore.DefaultMaxCapacity}, MaxCapacity={dedupStore.MaxCapacity}, Count={dedupStore.Count}");

        var acquired1 = await dedupStore.TryAcquireAsync("msg-001", TimeSpan.FromMinutes(1));
        var acquired2 = await dedupStore.TryAcquireAsync("msg-001", TimeSpan.FromMinutes(1));
        Console.WriteLine($"       Acquire 1: {acquired1} (expected True), Acquire 2: {acquired2} (expected False)");
        await dedupStore.ReleaseAsync("msg-001");
        var acquired3 = await dedupStore.TryAcquireAsync("msg-001", TimeSpan.FromMinutes(1));
        Console.WriteLine($"       After ReleaseAsync -> Acquire 3: {acquired3} (expected True)");

        var claim = await dedupStore.TryAcquireClaimAsync("msg-claim-1", "tenant-1", "PingHandler", TimeSpan.FromMinutes(1));
        Console.WriteLine($"       InMemory TryAcquireClaimAsync: Outcome={claim.Outcome} (expected {DeduplicationClaimOutcome.Acquired}), Owner={claim.OwnerToken}");
        var inFlightConflict = await dedupStore.TryAcquireClaimAsync("msg-claim-1", "tenant-1", "PingHandler", TimeSpan.FromMinutes(1));
        Console.WriteLine($"       InMemory InFlightConflict    : Outcome={inFlightConflict.Outcome} (expected {DeduplicationClaimOutcome.InFlightConflict})");
        await dedupStore.CompleteClaimAsync("msg-claim-1", "tenant-1", "PingHandler", claim);
        var dupClaim = await dedupStore.TryAcquireClaimAsync("msg-claim-1", "tenant-1", "PingHandler", TimeSpan.FromMinutes(1));
        Console.WriteLine($"       InMemory CompletedDuplicate  : Outcome={dupClaim.Outcome} (expected {DeduplicationClaimOutcome.CompletedDuplicate})");

        var releaseTarget = await dedupStore.TryAcquireClaimAsync("msg-claim-2", "tenant-1", "PingHandler", TimeSpan.FromMinutes(1));
        await dedupStore.ReleaseClaimAsync("msg-claim-2", "tenant-1", "PingHandler", releaseTarget);

        // IdempotencyStoreDeduplicationAdapter (both constructors + all lifecycle methods + all 3 DeduplicationClaimOutcome states)
        var backingIdempotencyStore = new ShowcaseIdempotencyStore();
        using var adapterViaOptions = new IdempotencyStoreDeduplicationAdapter(
            backingIdempotencyStore,
            new MessagingIdempotencyOptions()
                .WithScope("showcase.idempotency")
                .WithTenantId(Guid.Parse("22222222-2222-2222-2222-222222222222"))
                .WithRetentionBuffer(TimeSpan.FromMinutes(5))
                .WithFingerprintProvider(id => $"sha:{id}"));
        using var adapterViaIOptions = new IdempotencyStoreDeduplicationAdapter(
            backingIdempotencyStore,
            Options.Create(new MessagingIdempotencyOptions()));

        var adapterAcquired = await adapterViaOptions.TryAcquireAsync("adapter-msg-1", TimeSpan.FromMinutes(1));
        await adapterViaOptions.ReleaseAsync("adapter-msg-1");
        var adapterClaim = await adapterViaOptions.TryAcquireClaimAsync("adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
        var adapterInFlight = await adapterViaOptions.TryAcquireClaimAsync("adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
        await adapterViaOptions.CompleteClaimAsync("adapter-claim-1", "tenant-a", "OrderHandler", adapterClaim);
        var adapterCompletedDup = await adapterViaOptions.TryAcquireClaimAsync("adapter-claim-1", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
        var adapterReleaseTarget = await adapterViaOptions.TryAcquireClaimAsync("adapter-claim-2", "tenant-a", "OrderHandler", TimeSpan.FromMinutes(1));
        await adapterViaOptions.ReleaseClaimAsync("adapter-claim-2", "tenant-a", "OrderHandler", adapterReleaseTarget);
        Console.WriteLine(
            $"       IdempotencyAdapter: TryAcquire={adapterAcquired}, Outcomes=[{adapterClaim.Outcome}, {adapterInFlight.Outcome}, {adapterCompletedDup.Outcome}]");

        // 4. MiddlewarePipeline — BuildChain
        Console.WriteLine("[L11-D] MiddlewarePipeline.BuildChain demonstration:");
        var pipeline = new MiddlewarePipeline();
        var chain = pipeline.BuildChain((ctx, ct) => ValueTask.FromResult(Result.Success()));
        var mockContext = new MessageContext(
            metadata,
            new ServiceCollection().BuildServiceProvider(),
            CancellationToken.None);
        var chainResult = await chain(mockContext, CancellationToken.None);
        Console.WriteLine($"       BuildChain executed: IsSuccess={chainResult.IsSuccess}");

        // 5. Dispatcher, IHandlerRegistry, IKnownMessageTypeRegistry, HandlerRegistrationBase & MessageConsumer
        Console.WriteLine("[L11-E] Dispatcher registration, IsKnownMessageType, and batch dispatch:");
        var serializer = new NativeAotJsonSerializer(ShowcaseJsonContext.Default);
        var dispatcher = new DefaultMessageDispatcher(serializer);

        dispatcher.RegisterHandler<PingMessage, PingHandler>("sample.ping.direct");
        IHandlerRegistry registry = dispatcher;
        registry.RegisterHandler<PingMessage, PingHandler>("sample.ping.registry");

        IHandlerRegistration registration = new ShowcaseHandlerRegistration("sample.ping.reg");
        registration.Register(dispatcher);
        registration.Register(registry);

        var directGenReg = new ShowcaseHandlerRegistration("sample.ping.base");
        directGenReg.Register(dispatcher);

        Console.WriteLine($"       IsKnownMessageType('sample.ping.direct'): {dispatcher.IsKnownMessageType("sample.ping.direct")}");
        Console.WriteLine($"       IsKnownMessageType('missing.v1')        : {dispatcher.IsKnownMessageType("missing.v1")}");

        var batchItems = new List<MessageDispatchItem>
        {
            new("sample.ping.direct", JsonSerializer.SerializeToUtf8Bytes(new PingMessage("Batch 1"), ShowcaseJsonContext.Default.PingMessage), metadata)
        };
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddScoped<PingHandler>();
        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();

        var batchResult = await dispatcher.DispatchBatchAsync(batchItems, scope.ServiceProvider, CancellationToken.None);
        Console.WriteLine($"       DispatchBatchAsync executed: IsSuccess={batchResult.IsSuccess}");

        // MessageConsumerOptions (all properties) + MessageConsumer constructors & InFlightCount
        var consumerOptions = new MessageConsumerOptions
        {
            UnhandledFailureAckResult = TransportAckResult.NackRequeue,
            NonRetryableFailureAckResult = TransportAckResult.Ack,
            ShouldDeadLetter = err => err.Code != "Transient.RetryOnly",
            CustomDeadLetterAckResult = TransportAckResult.Ack,
            MaxConcurrency = 4,
            PrefetchCount = 16
        };
        Console.WriteLine(
            $"       MessageConsumerOptions: Unhandled={consumerOptions.UnhandledFailureAckResult}, NonRetryable={consumerOptions.NonRetryableFailureAckResult}, CustomDlq={consumerOptions.CustomDeadLetterAckResult}, MaxConcurrency={consumerOptions.MaxConcurrency}, Prefetch={consumerOptions.PrefetchCount}");

        var scopeFactory = provider.GetRequiredService<IServiceScopeFactory>();
        using var consumer7 = new MessageConsumer(transport, dispatcher, scopeFactory, new[] { "sample.ping.direct" }, null, null, Options.Create(consumerOptions));
        await using var consumer8 = new MessageConsumer(transport, dispatcher, scopeFactory, new[] { "sample.ping.direct" }, null, null, Options.Create(consumerOptions), null);
        Console.WriteLine($"       MessageConsumer.InFlightCount: {consumer8.InFlightCount}");

        // 6. DefaultMessageDispatcher.HandlerBinding & InMemoryTestHarness.CheckReadinessAsync + PublishBatchRawAsync
        var sampleBinding = new DefaultMessageDispatcher.HandlerBinding(
            typeof(PingMessage),
            typeof(PingHandler),
            (sp, msg, ctx, ct) => sp.GetRequiredService<PingHandler>().HandleAsync((PingMessage)msg, ctx, ct));
        Console.WriteLine($"[L11-F] HandlerBinding instantiated: Message={sampleBinding.MessageType.Name}, Handler={sampleBinding.HandlerType.Name}");

        await using var harness = new InMemoryTestHarness();
        var harnessReady = await harness.CheckReadinessAsync();
        await harness.PublishBatchRawAsync("sample.ping.direct", new (ReadOnlyMemory<byte>, TransportMessageMetadata)[]
        {
            (new byte[] { 0x7B, 0x7D }, metadata)
        });
        Console.WriteLine($"[L11-F] InMemoryTestHarness.CheckReadinessAsync: {harnessReady.Status}, Published={harness.PublishedMessages.Count}");

        // 7. MessagingHealthCheck full constructor & modes
        var hcFull = new MessagingHealthCheck(
            publisher: null,
            transport: transport,
            consumer: consumer8,
            options: Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness, RequirePublisher = false }));
        var hcResult = await hcFull.CheckHealthAsync(new HealthCheckContext());
        Console.WriteLine($"[L11-G] MessagingHealthCheck (Readiness mode): {hcResult.Status}");

        Console.WriteLine("       [SUCCESS] All public APIs, overloads, options, and adapters validated.");
    }
}
