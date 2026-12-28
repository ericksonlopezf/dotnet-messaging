// Copyright © Erickson Lopez. MIT License.
using System;

namespace EricksonLopez.Messaging.RabbitMQ.Tests;

using System.Linq;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Hosting;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.RabbitMQ;
using global::RabbitMQ.Client;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

[Trait("Category", "Unit")]
public class RabbitMqMessagingServiceCollectionExtensionsTests
{
    [Fact]
    public void AddRabbitMqMessagingTransport_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddRabbitMqMessagingTransport();
        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .WithMessage("*Service collection cannot be null.*");
    }

    [Fact]
    public void AddRabbitMqMessagingTransport_WithoutConfigure_RegistersSingletonTransport()
    {
        var services = new ServiceCollection();
        var factory = Substitute.For<IConnectionFactory>();
        services.AddSingleton(factory);
        services.AddRabbitMqMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transport = provider.GetService<IMessageTransport>();
        transport.Should().NotBeNull();
        transport.Should().BeOfType<RabbitMqMessageTransport>();
    }

    [Fact]
    public void AddRabbitMqMessagingTransport_WithConfigure_RegistersOptionsAndSingleton()
    {
        var services = new ServiceCollection();
        services.AddRabbitMqMessagingTransport(cfg =>
        {
            cfg.HostName = "custom-rabbit";
            cfg.Port = 5672;
            cfg.ExchangeName = "custom-exchange";
        });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<RabbitMqTransportOptions>>().Value;
        options.HostName.Should().Be("custom-rabbit");
        options.ExchangeName.Should().Be("custom-exchange");

        var transport = provider.GetService<IMessageTransport>();
        transport.Should().NotBeNull();
        transport.Should().BeOfType<RabbitMqMessageTransport>();
    }

    [Fact]
    public void AddRabbitMqMessagingTransport_WhenPreExistingTransportRegistered_ReplacesWithRabbitMqTransport()
    {
        var services = new ServiceCollection();
        var existingTransport = Substitute.For<IMessageTransport>();
        services.AddSingleton(existingTransport);

        var factory = Substitute.For<IConnectionFactory>();
        services.AddSingleton(factory);
        services.AddRabbitMqMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transports = System.Linq.Enumerable.ToList(provider.GetServices<IMessageTransport>());
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<RabbitMqMessageTransport>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AddMessaging_And_AddRabbitMq_OrderInvariance_RegistersExactlyOneTransportAndOneHostedService(bool addMessagingFirst)
    {
        var services = new ServiceCollection();
        var factory = Substitute.For<IConnectionFactory>();
        services.AddSingleton(factory);

        if (addMessagingFirst)
        {
            services.AddMessaging();
            services.AddRabbitMqMessagingTransport();
        }
        else
        {
            services.AddRabbitMqMessagingTransport();
            services.AddMessaging();
        }

        using var provider = services.BuildServiceProvider();
        var transports = provider.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<RabbitMqMessageTransport>();

        var hostedServices = provider.GetServices<IHostedService>()
            .Where(s => s is MessagingConsumerHostedService)
            .ToList();
        hostedServices.Should().ContainSingle();
    }
}
