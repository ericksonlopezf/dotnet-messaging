// Copyright © Erickson Lopez. MIT License.
using System;
using AwesomeAssertions;
using EricksonLopez.Idempotency;
using EricksonLopez.Messaging.Contracts;
using EricksonLopez.Messaging.Middleware;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using NSubstitute;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

public sealed class MessagingIdempotencyServiceCollectionExtensionsTests
{
    [Fact]
    public void AddMessagingIdempotency_NullServices_ThrowsArgumentNullException()
    {
        var act = () => ((IServiceCollection)null!).AddMessagingIdempotency();
        act.Should().Throw<ArgumentNullException>().WithParameterName("services");
    }

    [Fact]
    public void AddMessagingIdempotency_WithConfigureAction_ConfiguresOptionsCorrectly()
    {
        var services = new ServiceCollection();
        var customTenant = Guid.NewGuid();

        services.AddSingleton(Substitute.For<IIdempotencyStore>());
        services.AddMessagingIdempotency(options =>
        {
            options.Scope = "custom.di.scope";
            options.TenantId = customTenant;
            options.RetentionBuffer = TimeSpan.FromMinutes(3);
        });

        using var provider = services.BuildServiceProvider();
        var options = provider.GetRequiredService<IOptions<MessagingIdempotencyOptions>>().Value;

        options.Scope.Should().Be("custom.di.scope");
        options.TenantId.Should().Be(customTenant);
        options.RetentionBuffer.Should().Be(TimeSpan.FromMinutes(3));
    }

    [Fact]
    public void AddMessagingIdempotency_CalledAfterAddMessaging_ReplacesDefaultStore()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IIdempotencyStore>());

        // 1. Core messaging registered first with in-memory deduplication
        services.AddMessaging(builder => builder.AddDeduplication());

        // 2. Idempotency bridge registered second
        services.AddMessagingIdempotency();

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IMessageDeduplicationStore>();

        store.Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();
    }

    [Fact]
    public void AddMessagingIdempotency_CalledBeforeAddMessaging_PreservesIdempotencyAdapter()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(Substitute.For<IIdempotencyStore>());

        // 1. Idempotency bridge registered first
        services.AddMessagingIdempotency();

        // 2. Core messaging registered second with deduplication
        services.AddMessaging(builder => builder.AddDeduplication());

        using var provider = services.BuildServiceProvider();
        var store = provider.GetRequiredService<IMessageDeduplicationStore>();

        store.Should().BeOfType<IdempotencyStoreDeduplicationAdapter>();
    }
}
