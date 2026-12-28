// Copyright © Erickson Lopez. MIT License.
using System;
using System.Linq;
using System.Threading;
using System.Threading.Tasks;
using AwesomeAssertions;
using EricksonLopez.Messaging;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Extensions;
using EricksonLopez.Messaging.Middleware;
using EricksonLopez.Messaging.Transport;
using EricksonLopez.Result;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace EricksonLopez.Messaging.Tests.Extensions;

public sealed class MessagingExtensionGuardAndBuilderContractTests
{
    private sealed record GuardTestV1Message(string Id) : IMessage;

    private sealed record GuardTestV2Message(string Id) : IMessage;

    private sealed class GuardTestV1Handler : IMessageHandler<GuardTestV1Message>
    {
        public ValueTask<global::EricksonLopez.Result.Result> HandleAsync(
            GuardTestV1Message message,
            MessageContext context,
            CancellationToken cancellationToken = default) =>
            ValueTask.FromResult(global::EricksonLopez.Result.Result.Success());
    }

    private sealed class GuardTestV1ToV2Upcaster : IMessageUpcaster<GuardTestV1Message, GuardTestV2Message>
    {
        public GuardTestV2Message Upcast(GuardTestV1Message oldMessage, TransportMessageMetadata metadata) =>
            new(oldMessage.Id);
    }

    [Fact]
    public void AddMessagingHealthChecks_NullServices_ThrowsDirectlyFromMessagingHealthCheckExtensions()
    {
        IServiceCollection nullServices = null!;

        Action addDefault = () => nullServices.AddMessagingHealthCheck();
        addDefault.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");

        Action addLiveness = () => nullServices.AddMessagingLivenessCheck();
        addLiveness.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .Which.StackTrace.Should().NotContain("MessagingHealthCheckExtensions.AddMessagingHealthCheck(");

        Action addReadiness = () => nullServices.AddMessagingReadinessCheck();
        addReadiness.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .Which.StackTrace.Should().NotContain("MessagingHealthCheckExtensions.AddMessagingHealthCheck(");
    }

    [Fact]
    public void AddMessageHandlerAndUpcaster_NullServices_ThrowDirectlyFromMessagingServiceCollectionExtensions()
    {
        IServiceCollection nullServices = null!;

        Action addHandler = () => nullServices.AddMessageHandler<GuardTestV1Message, GuardTestV1Handler>();
        addHandler.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");

        Action addUpcaster = () => nullServices.AddMessageUpcaster<GuardTestV1Message, GuardTestV2Message, GuardTestV1ToV2Upcaster>();
        addUpcaster.Should().Throw<ArgumentNullException>()
            .WithParameterName("services")
            .Which.StackTrace.Should().NotContain("ServiceCollectionServiceExtensions");
    }

    [Fact]
    public void AddRetry_WhenOtherMiddlewaresExist_PreservesNonRetryMiddlewaresAndReplacesOnlyRetryMiddleware()
    {
        var services = new ServiceCollection();
        var builder = new MessagingOptionsBuilder(services);

        builder.AddExceptionHandling();
        builder.AddRetry();
        builder.AddRetry();

        var middlewares = services.Where(d => d.ServiceType == typeof(IMessageMiddleware)).ToList();
        middlewares.Should().HaveCount(2);
        middlewares.Should().ContainSingle(d => d.ImplementationType == typeof(ExceptionHandlingMiddleware));
        middlewares.Should().ContainSingle(d => d.ImplementationInstance is RetryMiddleware);
    }
}
