// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using Amazon.SQS;
using AwesomeAssertions;
using EricksonLopez.Messaging.Hosting;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Messaging.Transport.AwsSqs;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.AwsSqs.Tests;

[Trait("Category", "Unit")]
public class AwsSqsMessagingServiceCollectionExtensionsTests
{
    [Fact]
    public void AddAwsSqsMessagingTransport_NullServices_ThrowsArgumentNullException()
    {
        IServiceCollection? services = null;
        Action act = () => services!.AddAwsSqsMessagingTransport();
        act.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .WithMessage("*Service collection cannot be null.*");
    }

    [Fact]
    public void AddAwsSqsMessagingTransport_WithoutConfigure_RegistersSingletonTransport()
    {
        var services = new ServiceCollection();
        var client = Substitute.For<IAmazonSQS>();
        services.AddSingleton(client);
        services.AddAwsSqsMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transport = provider.GetService<IMessageTransport>();
        transport.Should().NotBeNull();
        transport.Should().BeOfType<AwsSqsMessageTransport>();
    }

    [Fact]
    public void AddAwsSqsMessagingTransport_WithConfigure_RegistersOptionsAndSingleton()
    {
        var services = new ServiceCollection();
        var client = Substitute.For<IAmazonSQS>();
        services.AddSingleton(client);
        services.AddAwsSqsMessagingTransport(cfg =>
        {
            cfg.Region = "sa-east-1";
            cfg.WaitTimeSeconds = 15;
        });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<AwsSqsTransportOptions>>().Value;
        options.Region.Should().Be("sa-east-1");
        options.WaitTimeSeconds.Should().Be(15);

        var transport = provider.GetService<IMessageTransport>();
        transport.Should().NotBeNull();
        transport.Should().BeOfType<AwsSqsMessageTransport>();
    }

    [Fact]
    public void AddAwsSqsMessagingTransport_WhenPreExistingTransportRegistered_ReplacesWithAwsSqsTransport()
    {
        var services = new ServiceCollection();
        var existingTransport = Substitute.For<IMessageTransport>();
        services.AddSingleton(existingTransport);

        var client = Substitute.For<IAmazonSQS>();
        services.AddSingleton(client);
        services.AddAwsSqsMessagingTransport();

        using var provider = services.BuildServiceProvider();
        var transports = System.Linq.Enumerable.ToList(provider.GetServices<IMessageTransport>());
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<AwsSqsMessageTransport>();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public void AddMessaging_And_AddAwsSqs_OrderInvariance_RegistersExactlyOneTransportAndOneHostedService(bool addMessagingFirst)
    {
        var services = new ServiceCollection();
        var client = Substitute.For<IAmazonSQS>();
        services.AddSingleton(client);

        if (addMessagingFirst)
        {
            services.AddMessaging();
            services.AddAwsSqsMessagingTransport();
        }
        else
        {
            services.AddAwsSqsMessagingTransport();
            services.AddMessaging();
        }

        using var provider = services.BuildServiceProvider();
        var transports = provider.GetServices<IMessageTransport>().ToList();
        transports.Should().ContainSingle();
        transports[0].Should().BeOfType<AwsSqsMessageTransport>();

        var hostedServices = provider.GetServices<IHostedService>()
            .Where(s => s is MessagingConsumerHostedService)
            .ToList();
        hostedServices.Should().ContainSingle();
    }
}
