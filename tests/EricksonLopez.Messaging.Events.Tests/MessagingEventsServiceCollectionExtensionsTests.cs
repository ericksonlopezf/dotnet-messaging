// Copyright © Erickson Lopez. MIT License.
using System;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Events.Contracts;
using EricksonLopez.Events.Envelopes;
using EricksonLopez.Events.Identifiers;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Events;
using Microsoft.Extensions.DependencyInjection;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Events.Tests;

[Trait("Category", "Unit")]
public sealed class MessagingEventsServiceCollectionExtensionsTests
{
    private sealed record TestDomainEvent(string Name) : IIntegrationEvent
    {
        public EventId Id { get; init; } = EventId.New();
        public DateTimeOffset OccurredAt { get; init; } = DateTimeOffset.UtcNow;
    }

    private sealed class TestEventHandler : IEventHandler<TestDomainEvent>
    {
        public ValueTask HandleAsync(TestDomainEvent @event, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
    }

    private sealed class TestEnvelopeEventHandler : IEnvelopeEventHandler<TestDomainEvent>
    {
        public ValueTask HandleAsync(IEventEnvelope<TestDomainEvent> envelope, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
    }

    [Fact]
    public void AddMessagingEventPublisher_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddMessagingEventPublisher();
        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .WithMessage("*Service collection cannot be null.*");
    }

    [Fact]
    public void AddMessagingEventPublisher_WithoutConfigure_RegistersSingletonOptionsAndScopedPublisher()
    {
        var services = new ServiceCollection();
        var publisher = Substitute.For<IMessagePublisher>();
        services.AddSingleton(publisher);

        services.AddMessagingEventPublisher();

        using var provider = services.BuildServiceProvider();
        var options = provider.GetService<MessagingEventsOptions>();
        options.Should().NotBeNull();
        options!.ThrowOnFailure.Should().BeTrue();

        var eventPublisher = provider.GetService<IEventPublisher>();
        eventPublisher.Should().NotBeNull();
        eventPublisher.Should().BeOfType<MessagingEventPublisher>();
    }

    [Fact]
    public void AddMessagingEventPublisher_WithConfigure_AppliesOptionsAndRegistersSingleton()
    {
        var services = new ServiceCollection();
        var publisher = Substitute.For<IMessagePublisher>();
        services.AddSingleton(publisher);

        services.AddMessagingEventPublisher(cfg =>
        {
            cfg.ThrowOnFailure = false;
            cfg.DestinationResolver = t => "my.custom.destination";
        });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<MessagingEventsOptions>();
        options.ThrowOnFailure.Should().BeFalse();
        options.DestinationResolver.Should().NotBeNull();
        options.DestinationResolver!(typeof(int)).Should().Be("my.custom.destination");

        var eventPublisher = provider.GetRequiredService<IEventPublisher>();
        eventPublisher.Should().NotBeNull();
        eventPublisher.Should().BeOfType<MessagingEventPublisher>();
    }

    [Fact]
    public void AddMessagingCloudEventHandler_WhenServicesNull_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddMessagingCloudEventHandler<TestDomainEvent, TestEventHandler>();
        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .WithMessage("*Service collection cannot be null.*");
    }

    [Fact]
    public void AddMessagingCloudEventHandler_WhenCalled_RegistersAdapterAndEventHandler()
    {
        var services = new ServiceCollection();
        services.AddMessagingCloudEventHandler<TestDomainEvent, TestEventHandler>();

        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();

        var adapter = scope.ServiceProvider.GetRequiredService<IMessageHandler<EricksonLopez.Events.CloudEvents.CloudEvent<TestDomainEvent>>>();
        adapter.Should().BeOfType<CloudEventMessageHandlerAdapter<TestDomainEvent>>();
        scope.ServiceProvider.GetRequiredService<IEventHandler<TestDomainEvent>>().Should().BeOfType<TestEventHandler>();
    }

    [Fact]
    public void AddMessagingCloudEventEnvelopeHandler_WhenServicesNull_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddMessagingCloudEventEnvelopeHandler<TestDomainEvent, TestEnvelopeEventHandler>();
        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .WithMessage("*Service collection cannot be null.*");
    }

    [Fact]
    public void AddMessagingCloudEventEnvelopeHandler_WhenCalled_RegistersAdapterAndEnvelopeHandler()
    {
        var services = new ServiceCollection();
        services.AddMessagingCloudEventEnvelopeHandler<TestDomainEvent, TestEnvelopeEventHandler>();

        using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();

        var adapter = scope.ServiceProvider.GetRequiredService<IMessageHandler<EricksonLopez.Events.CloudEvents.CloudEvent<TestDomainEvent>>>();
        adapter.Should().BeOfType<CloudEventMessageHandlerAdapter<TestDomainEvent>>();
        scope.ServiceProvider.GetRequiredService<IEnvelopeEventHandler<TestDomainEvent>>().Should().BeOfType<TestEnvelopeEventHandler>();
    }
}
