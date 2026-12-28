// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.HealthChecks;
using EricksonLopez.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;
using NSubstitute;
using NSubstitute.ExceptionExtensions;
using Xunit;

namespace EricksonLopez.Messaging.Tests.HealthChecks;

[Trait("Category", "Unit")]
public class MessagingHealthCheckTests
{
    public interface ITestReadinessTransport : IMessageTransport, ITransportReadinessCheck
    {
    }

    [Fact]
    public void Constructor_Default_SetsNullPublisher()
    {
        // Act
        var healthCheck = new MessagingHealthCheck();

        // Assert
        healthCheck.Should().NotBeNull();
    }

    [Fact]
    public async Task CheckHealthAsync_WhenPublisherIsNull_ReturnsDegradedResult()
    {
        // Arrange
        var healthCheck = new MessagingHealthCheck(publisher: null);
        var context = new HealthCheckContext();

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Be("Message publisher is not registered in the service provider.");
    }

    [Fact]
    public async Task CheckHealthAsync_WhenPublisherIsRegistered_ReturnsHealthyResult()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var healthCheck = new MessagingHealthCheck(publisher);
        var context = new HealthCheckContext();

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Be("Messaging transport is active and ready to publish messages.");
    }

    [Fact]
    public async Task CheckHealthAsync_LivenessMode_WhenNoComponentsRegistered_ReturnsDegraded()
    {
        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(options: options);
        var context = new HealthCheckContext();

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Contain("No messaging components");
    }

    [Fact]
    public async Task CheckHealthAsync_LivenessMode_WhenPublisherRegistered_ReturnsHealthy()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, options: options);
        var context = new HealthCheckContext();

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging components are registered and alive");
    }

    [Fact]
    public async Task CheckHealthAsync_LivenessMode_WhenTransportRegisteredAndRequirePublisherFalse_ReturnsHealthy()
    {
        var transport = Substitute.For<IMessageTransport>();
        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Liveness,
            RequirePublisher = false
        });
        var healthCheck = new MessagingHealthCheck(transport: transport, options: options);
        var context = new HealthCheckContext();

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Healthy);
    }

    [Fact]
    public async Task CheckHealthAsync_ReadinessMode_WhenTransportIsReadinessCheck_AndUnhealthy_ReturnsUnhealthy()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Connection socket closed")));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);
        var context = new HealthCheckContext();

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Be("Connection socket closed");
    }

    [Fact]
    public async Task CheckHealthAsync_ReadinessMode_WhenTransportThrows_ReturnsUnhealthy()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new InvalidOperationException("TCP connection reset"));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);
        var context = new HealthCheckContext();

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Contain("Transport readiness check threw an exception");
    }

    [Fact]
    public async Task CheckHealthAsync_AutoMode_WithLivenessTag_ExecutesLiveness()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var healthCheck = new MessagingHealthCheck(publisher: publisher);
        var registration = new HealthCheckRegistration("test-live", healthCheck, null, new[] { "live" });
        var context = new HealthCheckContext { Registration = registration };

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging components are registered and alive");
    }

    [Fact]
    public async Task CheckHealthAsync_AutoMode_WithReadinessTag_ExecutesReadiness()
    {
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Healthy("AMQP channel ready")));

        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport);
        var registration = new HealthCheckRegistration("test-ready", healthCheck, null, new[] { "readiness" });
        var context = new HealthCheckContext { Registration = registration };

        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Be("AMQP channel ready");
    }

    [Fact]
    public void AddMessagingHealthCheck_WhenServicesNull_ThrowsArgumentNullException()
    {
        // Arrange
        IServiceCollection? services = null;

        // Act
        Action act = () => services!.AddMessagingHealthCheck();

        // Assert
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddMessagingHealthCheck_ValidServices_RegistersTransientHealthCheck()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        var returnedServices = services.AddMessagingHealthCheck();

        // Assert
        returnedServices.Should().BeSameAs(services);
        using var provider = services.BuildServiceProvider();
        var healthCheck = provider.GetService<IHealthCheck>();
        healthCheck.Should().NotBeNull();
        healthCheck.Should().BeOfType<MessagingHealthCheck>();
    }

    [Fact]
    public void AddMessagingLivenessCheck_OnHealthChecksBuilder_RegistersLivenessMode()
    {
        var services = new ServiceCollection();
        services.AddMessagingLivenessCheck();

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingHealthCheckOptions>>().Value;
        options.Mode.Should().Be(MessagingHealthCheckMode.Liveness);
    }

    [Fact]
    public void AddMessagingReadinessCheck_OnHealthChecksBuilder_RegistersReadinessMode()
    {
        var services = new ServiceCollection();
        services.AddMessagingReadinessCheck();

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingHealthCheckOptions>>().Value;
        options.Mode.Should().Be(MessagingHealthCheckMode.Readiness);
    }
}
