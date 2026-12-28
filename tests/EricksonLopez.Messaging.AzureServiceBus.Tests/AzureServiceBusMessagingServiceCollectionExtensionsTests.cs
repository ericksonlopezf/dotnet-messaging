// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using AwesomeAssertions;
using Azure.Messaging.ServiceBus;
using EricksonLopez.Messaging.Hosting;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.AzureServiceBus;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.AzureServiceBus.Tests;

[Trait("Category", "Unit")]
public class AzureServiceBusMessagingServiceCollectionExtensionsTests
{
    [Fact]
    public void AddAzureServiceBusMessagingTransport_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddAzureServiceBusMessagingTransport();
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddAzureServiceBusMessagingTransport_WithoutConfigure_RegistersSingletonTransport()
    {
        var services = new ServiceCollection();
        var client = Substitute.For<ServiceBusClient>();
        services.AddSingleton(client);

        services.AddAzureServiceBusMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transport = provider.GetService<IMessageTransport>();
        transport.Should().NotBeNull();
        transport.Should().BeOfType<AzureServiceBusMessageTransport>();
    }

    [Fact]
    public void AddAzureServiceBusMessagingTransport_WhenPreExistingTransportRegistered_ReplacesWithAzureServiceBusTransport()
    {
        var services = new ServiceCollection();
        var existingTransport = Substitute.For<IMessageTransport>();
        services.AddSingleton(existingTransport);

        var client = Substitute.For<ServiceBusClient>();
        services.AddSingleton(client);

        services.AddAzureServiceBusMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transports = provider.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<AzureServiceBusMessageTransport>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AddMessaging_And_AddAzureServiceBus_OrderInvariance_RegistersExactlyOneTransportAndOneHostedService(bool addMessagingFirst)
    {
        var services = new ServiceCollection();
        var client = Substitute.For<ServiceBusClient>();
        services.AddSingleton(client);

        if (addMessagingFirst)
        {
            services.AddMessaging();
            services.AddAzureServiceBusMessagingTransport();
        }
        else
        {
            services.AddAzureServiceBusMessagingTransport();
            services.AddMessaging();
        }

        using var provider = services.BuildServiceProvider();
        var transports = provider.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<AzureServiceBusMessageTransport>();

        var hostedServices = provider.GetServices<IHostedService>()
            .Where(s => s is MessagingConsumerHostedService)
            .ToList();
        hostedServices.Should().ContainSingle();
    }
}
