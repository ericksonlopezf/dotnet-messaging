// Copyright © Erickson Lopez. MIT License.
using System;
using AwesomeAssertions;
using Xunit;

namespace EricksonLopez.Messaging.Idempotency.Tests;

public sealed class MessagingIdempotencyOptionsTests
{
    [Fact]
    public void Constructor_DefaultOptions_HaveExpectedValues()
    {
        var options = new MessagingIdempotencyOptions();

        options.Scope.Should().Be("messaging.deduplication");
        options.TenantId.Should().BeNull();
        options.RetentionBuffer.Should().Be(TimeSpan.Zero);
        options.FingerprintProvider.Should().BeNull();
    }

    [Fact]
    public void FluentConfiguration_AllMethods_SetPropertiesCorrectly()
    {
        var tenantId = Guid.NewGuid();
        var scope = "custom.scope";
        var buffer = TimeSpan.FromMinutes(15);
        Func<string, string> fp = id => $"fp-{id}";

        var options = new MessagingIdempotencyOptions()
            .WithTenantId(tenantId)
            .WithScope(scope)
            .WithRetentionBuffer(buffer)
            .WithFingerprintProvider(fp);

        options.TenantId.Should().Be(tenantId);
        options.Scope.Should().Be(scope);
        options.RetentionBuffer.Should().Be(buffer);
        options.FingerprintProvider.Should().BeSameAs(fp);
    }
}
