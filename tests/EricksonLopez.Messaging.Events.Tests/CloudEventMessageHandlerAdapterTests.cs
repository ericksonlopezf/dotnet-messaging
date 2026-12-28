// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.CloudEvents;
using EricksonLopez.Events.Context;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Events.Metadata;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Events.Tests;

[Trait("Category", "Unit")]
public sealed class CloudEventMessageHandlerAdapterTests
{
    public sealed record OrderPaidEvent(string OrderNumber, decimal Total) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    private static CloudEvent<OrderPaidEvent> CreateSampleCloudEvent(OrderPaidEvent? payload = null)
    {
        var evt = payload ?? new OrderPaidEvent("ORD-900", 125.50m);
        var metadata = EventMetadata.Empty with
        {
            CorrelationId = new CorrelationId("corr-cloud-1"),
            CausationId = new CausationId("cause-cloud-1"),
            TenantId = new TenantId("tenant-cloud-1"),
            Source = "urn:ericksonlopez:orders"
        };

        var envelope = new EventEnvelope<OrderPaidEvent>(evt, metadata);
        return envelope.ToCloudEvent(subject: "order/ORD-900");
    }

    private static MessageContext CreateMessageContext(IServiceProvider sp)
    {
        var metadata = new TransportMessageMetadata(
            MessageId: "msg-1",
            MessageType: "OrderPaidEvent",
            Timestamp: DateTimeOffset.UtcNow,
            CorrelationId: "corr-cloud-1",
            TenantId: "tenant-cloud-1");
        return new MessageContext(metadata, sp);
    }

    [Fact]
    public void Constructor_WhenServiceProviderNull_ThrowsArgumentNullException()
    {
        Action act = () => _ = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(null!);
        act.Should().Throw<ArgumentNullException>().WithParameterName("serviceProvider");
    }

    [Fact]
    public async Task HandleAsync_WhenMessageNull_ThrowsArgumentNullException()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);

        Func<Task> act = async () => await sut.HandleAsync(null!, CreateMessageContext(sp));
        await act.Should().ThrowExactlyAsync<ArgumentNullException>()
            .WithParameterName("message");
    }

    [Fact]
    public async Task HandleAsync_WhenContextNull_ThrowsArgumentNullException()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);

        Func<Task> act = async () => await sut.HandleAsync(CreateSampleCloudEvent(), null!);
        await act.Should().ThrowExactlyAsync<ArgumentNullException>();
    }

    [Fact]
    public async Task HandleAsync_WhenEnvelopeEventHandlerRegistered_InvokesWithRestoredEventContext()
    {
        IEventEnvelope<OrderPaidEvent>? capturedEnvelope = null;
        IEventEnvelope? ambientDuringHandle = null;

        var envelopeHandler = Substitute.For<IEnvelopeEventHandler<OrderPaidEvent>>();
        envelopeHandler.HandleAsync(Arg.Any<IEventEnvelope<OrderPaidEvent>>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedEnvelope = ci.ArgAt<IEventEnvelope<OrderPaidEvent>>(0);
                ambientDuringHandle = EventContext.Current;
                return ValueTask.CompletedTask;
            });

        var services = new ServiceCollection();
        services.AddSingleton(envelopeHandler);
        using var sp = services.BuildServiceProvider();

        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);
        var cloudEvent = CreateSampleCloudEvent();

        var result = await sut.HandleAsync(cloudEvent, CreateMessageContext(sp));

        result.IsSuccess.Should().BeTrue();
        capturedEnvelope.Should().NotBeNull();
        capturedEnvelope!.Payload.OrderNumber.Should().Be("ORD-900");
        capturedEnvelope.Metadata.CorrelationId.Value.Should().Be("corr-cloud-1");
        capturedEnvelope.Metadata.TenantId.Value.Should().Be("tenant-cloud-1");
        ambientDuringHandle.Should().BeSameAs(capturedEnvelope);
        EventContext.Current.Should().BeNull();
    }

    [Fact]
    public async Task HandleAsync_WhenEventHandlerRegistered_InvokesEventHandlerWithRestoredEventContext()
    {
        OrderPaidEvent? capturedPayload = null;
        string? ambientCorrelation = null;

        var eventHandler = Substitute.For<IEventHandler<OrderPaidEvent>>();
        eventHandler.HandleAsync(Arg.Any<OrderPaidEvent>(), Arg.Any<CancellationToken>())
            .Returns(ci =>
            {
                capturedPayload = ci.ArgAt<OrderPaidEvent>(0);
                ambientCorrelation = EventContext.Current?.Metadata.CorrelationId.Value;
                return ValueTask.CompletedTask;
            });

        var services = new ServiceCollection();
        services.AddSingleton(eventHandler);
        using var sp = services.BuildServiceProvider();

        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);
        var cloudEvent = CreateSampleCloudEvent();

        using var emptySp = new ServiceCollection().BuildServiceProvider();
        var result = await sut.HandleAsync(cloudEvent, CreateMessageContext(emptySp));

        result.IsSuccess.Should().BeTrue();
        capturedPayload.Should().NotBeNull();
        capturedPayload!.OrderNumber.Should().Be("ORD-900");
        ambientCorrelation.Should().Be("corr-cloud-1");
        EventContext.Current.Should().BeNull();
    }

    [Fact]
    public async Task HandleAsync_WhenBothHandlersRegistered_PrefersEnvelopeHandler()
    {
        var envelopeHandler = Substitute.For<IEnvelopeEventHandler<OrderPaidEvent>>();
        var eventHandler = Substitute.For<IEventHandler<OrderPaidEvent>>();

        var services = new ServiceCollection();
        services.AddSingleton(envelopeHandler);
        services.AddSingleton(eventHandler);
        using var sp = services.BuildServiceProvider();

        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);
        var result = await sut.HandleAsync(CreateSampleCloudEvent(), CreateMessageContext(sp));

        result.IsSuccess.Should().BeTrue();
        await envelopeHandler.Received(1).HandleAsync(Arg.Any<IEventEnvelope<OrderPaidEvent>>(), Arg.Any<CancellationToken>());
        await eventHandler.DidNotReceive().HandleAsync(Arg.Any<OrderPaidEvent>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HandleAsync_WhenNoHandlerRegistered_ReturnsNotFoundFailureResult()
    {
        using var sp = new ServiceCollection().BuildServiceProvider();
        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(sp);

        var result = await sut.HandleAsync(CreateSampleCloudEvent(), CreateMessageContext(sp));

        result.IsFailure.Should().BeTrue();
        result.Error.Code.Should().Be("Messaging.Events.HandlerNotFound");
    }

    [Fact]
    public async Task HandleAsync_WhenContextProviderAndAdapterProviderBothHaveHandlers_PrefersContextProvider()
    {
        var contextEnvelopeHandler = Substitute.For<IEnvelopeEventHandler<OrderPaidEvent>>();
        var fallbackEnvelopeHandler = Substitute.For<IEnvelopeEventHandler<OrderPaidEvent>>();
        var contextEventHandler = Substitute.For<IEventHandler<OrderPaidEvent>>();
        var fallbackEventHandler = Substitute.For<IEventHandler<OrderPaidEvent>>();

        using var fallbackSp = new ServiceCollection()
            .AddSingleton(fallbackEnvelopeHandler)
            .AddSingleton(fallbackEventHandler)
            .BuildServiceProvider();

        using var contextEnvelopeSp = new ServiceCollection()
            .AddSingleton(contextEnvelopeHandler)
            .BuildServiceProvider();

        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(fallbackSp);
        var ce = CreateSampleCloudEvent();

        var r1 = await sut.HandleAsync(ce, CreateMessageContext(contextEnvelopeSp));
        r1.IsSuccess.Should().BeTrue();
        await contextEnvelopeHandler.Received(1).HandleAsync(Arg.Any<IEventEnvelope<OrderPaidEvent>>(), Arg.Any<CancellationToken>());
        await fallbackEnvelopeHandler.DidNotReceive().HandleAsync(Arg.Any<IEventEnvelope<OrderPaidEvent>>(), Arg.Any<CancellationToken>());

        // Also verify context provider precedence vs adapter fallback for IEventHandler<TEvent>
        using var fallbackEventOnlySp = new ServiceCollection().AddSingleton(fallbackEventHandler).BuildServiceProvider();
        using var contextEventOnlySp = new ServiceCollection().AddSingleton(contextEventHandler).BuildServiceProvider();
        var sut2 = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(fallbackEventOnlySp);

        var r2 = await sut2.HandleAsync(ce, CreateMessageContext(contextEventOnlySp));
        r2.IsSuccess.Should().BeTrue();
        await contextEventHandler.Received(1).HandleAsync(Arg.Any<OrderPaidEvent>(), Arg.Any<CancellationToken>());
        await fallbackEventHandler.DidNotReceive().HandleAsync(Arg.Any<OrderPaidEvent>(), Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task HandleAsync_WhenContextProviderEmptyAndAdapterProviderHasEnvelopeHandler_UsesAdapterFallback()
    {
        var fallbackEnvelopeHandler = Substitute.For<IEnvelopeEventHandler<OrderPaidEvent>>();
        using var fallbackSp = new ServiceCollection().AddSingleton(fallbackEnvelopeHandler).BuildServiceProvider();
        using var emptyContextSp = new ServiceCollection().BuildServiceProvider();

        var sut = new CloudEventMessageHandlerAdapter<OrderPaidEvent>(fallbackSp);
        var result = await sut.HandleAsync(CreateSampleCloudEvent(), CreateMessageContext(emptyContextSp));

        result.IsSuccess.Should().BeTrue();
        await fallbackEnvelopeHandler.Received(1).HandleAsync(Arg.Any<IEventEnvelope<OrderPaidEvent>>(), Arg.Any<CancellationToken>());
    }
}
