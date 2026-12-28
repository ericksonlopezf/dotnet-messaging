// Copyright © Erickson Lopez. MIT License.
using System;
using System.Collections.Generic;
using System.Net.Sockets;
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

[Trait("Category", "EmpiricalChallenge")]
public class MilestoneRm2HealthCheckEmpiricalTests
{
    public interface ITestReadinessTransport : IMessageTransport, ITransportReadinessCheck
    {
    }

    [Fact]
    public async Task Liveness_WhenTransportReadinessFailsWithUnhealthy_ReturnsHealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Kafka broker connection timeout")));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);
        var context = new HealthCheckContext();

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert: Liveness must NOT fail when external broker transport is down
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging components are registered and alive in the host process.");
        await transport.DidNotReceiveWithAnyArgs().CheckReadinessAsync(default);
    }

    [Fact]
    public async Task Liveness_WhenTransportReadinessThrowsException_ReturnsHealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .ThrowsAsync(new SocketException((int)SocketError.ConnectionRefused));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);
        var context = new HealthCheckContext();

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert: Liveness ignores transport readiness failures and does not probe external broker
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging components are registered and alive");
        await transport.DidNotReceiveWithAnyArgs().CheckReadinessAsync(default);
    }

    [Fact]
    public async Task Liveness_WhenTransportDoesNotImplementReadiness_ReturnsHealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<IMessageTransport>(); // plain transport without ITransportReadinessCheck
        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
    }

    [Fact]
    public async Task Liveness_WhenNoComponentsRegistered_ReturnsDegraded()
    {
        // Arrange
        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Liveness });
        var healthCheck = new MessagingHealthCheck(publisher: null, transport: null, consumer: null, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Contain("No messaging components (publisher, transport, or consumer) are registered");
    }

    [Fact]
    public async Task Liveness_WhenRequirePublisherTrueAndPublisherMissing_ReturnsDegraded()
    {
        // Arrange
        var transport = Substitute.For<IMessageTransport>();
        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Liveness,
            RequirePublisher = true
        });
        var healthCheck = new MessagingHealthCheck(publisher: null, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Contain("Message publisher is not registered in the service provider.");
    }

    [Fact]
    public async Task Liveness_WhenRequirePublisherFalseAndPublisherMissing_WithTransportOrConsumer_ReturnsHealthy()
    {
        // Arrange
        var consumer = Substitute.For<IMessageConsumer>();
        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Liveness,
            RequirePublisher = false
        });
        var healthCheck = new MessagingHealthCheck(publisher: null, consumer: consumer, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
    }

    [Fact]
    public async Task Readiness_WhenTransportReadinessReturnsHealthy_ReturnsHealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Healthy("RabbitMQ cluster connected and active.")));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Be("RabbitMQ cluster connected and active.");
        await transport.Received(1).CheckReadinessAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task Readiness_WhenTransportReadinessReturnsUnhealthy_ReturnsUnhealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Broker partition 3 offline")));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Be("Broker partition 3 offline");
    }

    [Fact]
    public async Task Readiness_WhenTransportReadinessReturnsDegraded_ReturnsDegraded()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Degraded("High AMQP channel latency: 350ms")));

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Be("High AMQP channel latency: 350ms");
    }

    [Fact]
    public async Task Readiness_WhenTransportReadinessThrows_ReturnsUnhealthyWithException()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        var exception = new InvalidOperationException("Connection pool exhausted.");
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>()).ThrowsAsync(exception);

        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Contain("Transport readiness check threw an exception: Connection pool exhausted.");
        result.Exception.Should().BeSameAs(exception);
    }

    [Fact]
    public async Task Readiness_WhenTransportDoesNotImplementReadiness_GracefullyReturnsHealthy()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<IMessageTransport>(); // No ITransportReadinessCheck
        var options = Options.Create(new MessagingHealthCheckOptions { Mode = MessagingHealthCheckMode.Readiness });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging transport is active and ready to process messages.");
    }

    [Fact]
    public async Task Readiness_WhenValidateTransportReadinessIsFalse_SkipsReadinessCheck()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Offline")));

        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Readiness,
            ValidateTransportReadiness = false
        });
        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging transport is active and ready to process messages.");
        await transport.DidNotReceiveWithAnyArgs().CheckReadinessAsync(default);
    }

    [Fact]
    public async Task Readiness_WhenLivenessPrerequisiteFails_ReturnsDegradedWithoutCallingTransport()
    {
        // Arrange
        var transport = Substitute.For<ITestReadinessTransport>();
        var options = Options.Create(new MessagingHealthCheckOptions
        {
            Mode = MessagingHealthCheckMode.Readiness,
            RequirePublisher = true
        });
        var healthCheck = new MessagingHealthCheck(publisher: null, transport: transport, options: options);

        // Act
        var result = await healthCheck.CheckHealthAsync(new HealthCheckContext(), CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Degraded);
        result.Description.Should().Contain("Message publisher is not registered in the service provider.");
        await transport.DidNotReceiveWithAnyArgs().CheckReadinessAsync(default);
    }

    [Theory]
    [InlineData("live")]
    [InlineData("LIVE")]
    [InlineData("liveness")]
    [InlineData("LIVENESS")]
    public async Task AutoMode_WithLivenessTags_ResolvesLivenessAndIgnoresTransportFailure(string tag)
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Kafka broker is down")));

        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport);
        var registration = new HealthCheckRegistration("test-liveness", healthCheck, null, new[] { tag });
        var context = new HealthCheckContext { Registration = registration };

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging components are registered and alive in the host process.");
        await transport.DidNotReceiveWithAnyArgs().CheckReadinessAsync(default);
    }

    [Theory]
    [InlineData("ready")]
    [InlineData("READY")]
    [InlineData("readiness")]
    [InlineData("Readiness")]
    public async Task AutoMode_WithReadinessTags_ResolvesReadinessAndDetectsTransportFailure(string tag)
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Azure Service Bus namespace throttled")));

        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport);
        var registration = new HealthCheckRegistration("test-readiness", healthCheck, null, new[] { tag });
        var context = new HealthCheckContext { Registration = registration };

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Be("Azure Service Bus namespace throttled");
        await transport.Received(1).CheckReadinessAsync(Arg.Any<CancellationToken>());
    }

    [Fact]
    public async Task AutoMode_WithUnrelatedTags_FallsBackToCompositeCheck()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var transport = Substitute.For<ITestReadinessTransport>();
        transport.CheckReadinessAsync(Arg.Any<CancellationToken>())
            .Returns(ValueTask.FromResult(HealthCheckResult.Unhealthy("Transport down")));

        var healthCheck = new MessagingHealthCheck(publisher: publisher, transport: transport);
        var registration = new HealthCheckRegistration("test-composite", healthCheck, null, new[] { "custom-tag", "network" });
        var context = new HealthCheckContext { Registration = registration };

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert: Composite checks readiness
        result.Status.Should().Be(HealthStatus.Unhealthy);
        result.Description.Should().Be("Transport down");
    }

    [Fact]
    public async Task AutoMode_WithNullRegistration_FallsBackToCompositeCheck()
    {
        // Arrange
        var publisher = Substitute.For<IMessagePublisher>();
        var healthCheck = new MessagingHealthCheck(publisher: publisher);
        var context = new HealthCheckContext { Registration = null! };

        // Act
        var result = await healthCheck.CheckHealthAsync(context, CancellationToken.None);

        // Assert
        result.Status.Should().Be(HealthStatus.Healthy);
        result.Description.Should().Contain("Messaging transport is active and ready to publish messages.");
    }

    [Fact]
    public void ExtensionMethods_AddMessagingLivenessCheck_RegistersLivenessMode()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMessagingLivenessCheck();

        // Assert
        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingHealthCheckOptions>>().Value;
        options.Mode.Should().Be(MessagingHealthCheckMode.Liveness);
        var check = provider.GetRequiredService<IHealthCheck>();
        check.Should().BeOfType<MessagingHealthCheck>();
    }

    [Fact]
    public void ExtensionMethods_AddMessagingReadinessCheck_RegistersReadinessMode()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMessagingReadinessCheck();

        // Assert
        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingHealthCheckOptions>>().Value;
        options.Mode.Should().Be(MessagingHealthCheckMode.Readiness);
        var check = provider.GetRequiredService<IHealthCheck>();
        check.Should().BeOfType<MessagingHealthCheck>();
    }

    [Fact]
    public void ExtensionMethods_CustomOptionsConfigurator_IsHonored()
    {
        // Arrange
        var services = new ServiceCollection();

        // Act
        services.AddMessagingLivenessCheck(opts =>
        {
            opts.RequirePublisher = false;
            opts.ValidateTransportReadiness = false;
        });

        // Assert
        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingHealthCheckOptions>>().Value;
        options.Mode.Should().Be(MessagingHealthCheckMode.Liveness);
        options.RequirePublisher.Should().BeFalse();
        options.ValidateTransportReadiness.Should().BeFalse();
    }

    [Fact]
    public void ExtensionMethods_NullServices_ThrowsArgumentNullException()
    {
        // Arrange
        IServiceCollection? nullServices = null;

        // Act & Assert
        var act1 = () => nullServices!.AddMessagingLivenessCheck();
        act1.Should().Throw<ArgumentNullException>().WithParameterName("services");

        var act2 = () => nullServices!.AddMessagingReadinessCheck();
        act2.Should().Throw<ArgumentNullException>().WithParameterName("services");

        var act3 = () => nullServices!.AddMessagingHealthCheck();
        act3.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }
}
